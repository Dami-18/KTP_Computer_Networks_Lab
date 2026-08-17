/*
=====================================
Mini Project 1 Submission
Name: Damiya Gondha
Roll number: 23CS10021
=====================================
*/

#define _POSIX_C_SOURCE 199309L
#include "ksocket.h"

ktp_sockets *SM = NULL;
int k_errno = 0;

void detach_shm(void)
{
    if (SM != NULL)
    {
        shmdt(SM);
        SM = NULL;
    }
}

int attach_shm(void)
{
    if (SM != NULL)
        return 0;
    int shmid = shmget(SHM_KEY, sizeof(ktp_sockets), 0666);
    if (shmid < 0)
    {
        perror("shmget");
        return -1;
    }
    SM = (ktp_sockets *)shmat(shmid, NULL, 0);
    if (SM == (ktp_sockets *)-1)
    {
        perror("shmat");
        SM = NULL;
        return -1;
    }
    return 0;
}

// simulate drop message
int dropMessage(float p)
{
    float r = (float)rand() / (float)RAND_MAX; // random float in [0,1]
    return (int)(r < p);
}

/*
 * File descriptors are process-local, so a UDP socket created in this user process
 * cannot be directly used by the daemon process threads (thread_R/thread_S).
 * For this design, k_socket only allocates a logical KTP slot in shared memory,
 * and the daemon creates/binds the actual UDP socket later.
 * Basically, k_socket and k_bind just act as triggers for the daemon to create and bind the UDP socket,
 * and also set up the shared memory entry for that socket.
 * This is done to keep the design simpler and avoid the complexity of
 * passing FDs between processes, which can be tricky and platform-dependent.
 *
 * If we wanted user-created sockets to be consumed by the daemon, we would need
 * explicit FD passing (for example, sendmsg/recvmsg with SCM_RIGHTS over UNIX sockets).
 */

int k_socket(int domain, int type, int protocol)
{
    if (domain != AF_INET || type != SOCK_KTP)
    {
        k_errno = EINVAL;
        return -1;
    }
    if (attach_shm() < 0)
    {
        k_errno = ENOSPACE;
        return -1;
    }
    pthread_mutex_lock(&SM->global_mtx); // Serialize slot allocation across all clients
    int slot = -1;
    for (int i = 0; i < N; i++)
    {
        if (SM->entries[i].is_free && SM->entries[i].udp_sockfd < 0)
        { // free and fully reclaimed slot
            slot = i;
            break;
        }
    }
    if (slot < 0)
    {
        pthread_mutex_unlock(&SM->global_mtx);
        k_errno = ENOSPACE; // no free space
        return -1;
    }
    SM->entries[slot].is_free = 0;
    pthread_mutex_unlock(&SM->global_mtx);

    ktp_socket_entry *e = &SM->entries[slot];
    // initialise entry in shared memory; daemon creates actual UDP socket later
    pthread_mutex_lock(&e->local_mtx);
    e->pid = getpid();
    e->udp_sockfd = -1;
    e->is_bound = 0;
    memset(&e->src_addr, 0, sizeof(e->src_addr));
    memset(&e->dest_addr, 0, sizeof(e->dest_addr));
    memset(e->send_buf, 0, sizeof(e->send_buf));
    memset(e->send_buf_seq, 0, sizeof(e->send_buf_seq));
    memset(e->send_buf_state, 0, sizeof(e->send_buf_state));
    e->send_buf_count = 0;
    e->next_seq = 1; // sender starts at seq 1
    memset(e->recv_buf, 0, sizeof(e->recv_buf));
    memset(e->recv_buf_seq, 0, sizeof(e->recv_buf_seq));
    memset(e->recv_buf_occupied, 0, sizeof(e->recv_buf_occupied));
    e->recv_buf_count = 0;
    e->recv_next_seq = 1;

    // sender window - initial window covers BUFF_SIZE messages starting at seq 1
    e->swnd.window_size = BUFF_SIZE;
    e->swnd.base = 1;
    e->swnd.next_to_send = 1;
    e->swnd.unacked_count = 0;
    memset(e->swnd.seq_nums, 0, sizeof(e->swnd.seq_nums));
    clock_gettime(CLOCK_MONOTONIC, &e->swnd.last_sent_time);

    // receiver window - expects seq 1 first, buffer completely free
    e->rwnd.window_size = BUFF_SIZE;
    e->rwnd.expected_seq = 1;
    e->nospace = 0;
    e->last_ack_seq = 0;
    pthread_mutex_unlock(&e->local_mtx);
    return slot;
}

/*
 * k_bind stores the local and remote addresses in shared memory.
 * It marks this logical socket as bound.
 * The daemon later uses these addresses for real UDP bind/send checks.
 */
int k_bind(int sockfdslot, struct sockaddr_in *src_addr, struct sockaddr_in *dest_addr)
{
    if (attach_shm() < 0)
        return -1;
    ktp_socket_entry *e;
    e = &SM->entries[sockfdslot]; // sockfd = slot returned by k_socket

    pthread_mutex_lock(&e->local_mtx);
    if (e->is_free)
    {
        pthread_mutex_unlock(&e->local_mtx);
        k_errno = EINVAL;
        return -1;
    }
    if (e->is_bound)
    {
        pthread_mutex_unlock(&e->local_mtx);
        k_errno = EINVAL;
        return -1;
    }
    e->src_addr = *src_addr;   // local bind tuple that daemon will use
    e->dest_addr = *dest_addr; // fixed peer tuple used for validation + sends
    e->is_bound = 1;
    pthread_mutex_unlock(&e->local_mtx);
    return 0;
}

/*
 * k_sendto copies one message into the shared send buffer.
 * It only accepts the destination fixed during k_bind.
 * Sender daemon threads pick queued messages and transmit them.
 */
int k_sendto(int sockfdslot, const void *buf, size_t len, int flags, const struct sockaddr *dest_addr, socklen_t addrlen)
{
    if (attach_shm() < 0)
        return -1;
    if (sockfdslot < 0 || sockfdslot >= N)
    {
        perror("k_sendto: invalid sockfd");
        return -1;
    }

    ktp_socket_entry *e = &SM->entries[sockfdslot];
    pthread_mutex_lock(&e->local_mtx);

    // destination should match the address fixed by k_bind
    if (dest_addr == NULL || dest_addr->sa_family != AF_INET)
    {
        pthread_mutex_unlock(&e->local_mtx);
        k_errno = ENOTBOUND;
        return -1;
    }

    const struct sockaddr_in *dest_addr_in = (const struct sockaddr_in *)dest_addr;
    if (dest_addr_in->sin_addr.s_addr != e->dest_addr.sin_addr.s_addr || dest_addr_in->sin_port != e->dest_addr.sin_port)
    {
        pthread_mutex_unlock(&e->local_mtx);
        k_errno = ENOTBOUND;
        return -1;
    }

    // find a free send-buffer slot (state == 0)
    int freeslot = -1;
    for (int j = 0; j < BUFF_SIZE; j++)
    {
        if (e->send_buf_state[j] == 0)
        {
            freeslot = j;
            break;
        }
    }
    if (freeslot < 0)
    {
        pthread_mutex_unlock(&e->local_mtx);
        k_errno = ENOSPACE;
        return -1;
    }

    // copy payload - always store MSG_SIZE bytes (zero-pad if shorter)
    int copy_len = (len < MSG_SIZE) ? len : MSG_SIZE;
    memset(e->send_buf[freeslot], 0, MSG_SIZE);
    memcpy(e->send_buf[freeslot], buf, copy_len);

    // update send buffer metadata for daemon sender thread
    e->send_buf_seq[freeslot] = e->next_seq;
    e->send_buf_state[freeslot] = 1; // queued for daemon sender thread
    e->send_buf_count++;
    e->next_seq = (e->next_seq % (MAX_SEQ - 1)) + 1;

    pthread_mutex_unlock(&e->local_mtx);
    return copy_len;
}

/*
 * k_recvfrom reads the next in-order message from shared receive buffer.
 * If no expected message is available, it returns ENOMESSAGE.
 * On success, it removes the message and updates receive window state.
 */
int k_recvfrom(int sockfdslot, void *buf, size_t len, int flags, struct sockaddr *src_addr, socklen_t *addrlen)
{
    if (attach_shm() < 0)
        return -1;
    ktp_socket_entry *e = &SM->entries[sockfdslot];
    pthread_mutex_lock(&e->local_mtx);

    if (e->recv_buf_count == 0)
    {
        pthread_mutex_unlock(&e->local_mtx);
        k_errno = ENOMESSAGE;
        return -1;
    }

    int expected = e->recv_next_seq;
    int slot = expected % BUFF_SIZE; // expected sequence maps to deterministic slot
    if (!e->recv_buf_occupied[slot] || e->recv_buf_seq[slot] != expected)
    {
        pthread_mutex_unlock(&e->local_mtx);
        k_errno = ENOMESSAGE;
        return -1;
    }

    int copy_len = (len < MSG_SIZE) ? len : MSG_SIZE;
    memcpy(buf, e->recv_buf[slot], copy_len);

    // delete the message from table
    e->recv_buf_occupied[slot] = 0;
    e->recv_buf_seq[slot] = 0;
    memset(e->recv_buf[slot], 0, MSG_SIZE);
    e->recv_buf_count--;
    e->recv_next_seq = (e->recv_next_seq % (MAX_SEQ - 1)) + 1; // wrap sequence space 1..MAX_SEQ-1

    if (src_addr != NULL && addrlen != NULL && *addrlen >= sizeof(struct sockaddr_in))
    {
        struct sockaddr_in *src_addr_in = (struct sockaddr_in *)src_addr;
        *src_addr_in = e->dest_addr;
        *addrlen = sizeof(struct sockaddr_in);
    }

    // update rwnd: free space = BUFF_SIZE - occupied slots
    int in_use = 0;
    for (int j = 0; j < BUFF_SIZE; j++)
    {
        if (e->recv_buf_occupied[j])
            in_use++;
    }
    e->rwnd.window_size = BUFF_SIZE - in_use;
    pthread_mutex_unlock(&e->local_mtx);
    return copy_len;
}

/*
 * k_close tries graceful shutdown by waiting for queued/unacked sends.
 * After timeout, it force-closes and clears this shared socket slot.
 * If no sockets remain active, it detaches the shared memory mapping.
 */
int k_close(int sockfdslot)
{
    if (attach_shm() < 0)
        return -1;

    ktp_socket_entry *e = &SM->entries[sockfdslot];
    int should_detach = 0;
    int forced_close = 0;
    struct timespec close_start;
    clock_gettime(CLOCK_MONOTONIC, &close_start);

    // graceful close: wait for sender queue to drain and all in-flight messages to be ACKed
    while (1)
    { // wait for drain so close is graceful when possible
        pthread_mutex_lock(&e->local_mtx);

        int pending = (e->send_buf_count > 0) || (e->swnd.unacked_count > 0);
        pthread_mutex_unlock(&e->local_mtx);
        if (!pending)
            break;

        struct timespec now;
        clock_gettime(CLOCK_MONOTONIC, &now);
        double close_elapsed = (now.tv_sec - close_start.tv_sec) + (now.tv_nsec - close_start.tv_nsec) / 1e9;
        if (close_elapsed >= KCLOSE_MAX_WAIT_SEC)
        {
            forced_close = 1;
            break;
        }
        struct timespec pause_ts;
        pause_ts.tv_sec = 0;
        pause_ts.tv_nsec = 10 * 1000 * 1000;
        nanosleep(&pause_ts, NULL);
    }

    pthread_mutex_lock(&SM->global_mtx);
    pthread_mutex_lock(&e->local_mtx); // final teardown under locks

    memset(e->send_buf, 0, sizeof(e->send_buf));
    memset(e->send_buf_seq, 0, sizeof(e->send_buf_seq));
    memset(e->send_buf_state, 0, sizeof(e->send_buf_state));
    memset(e->recv_buf, 0, sizeof(e->recv_buf));
    memset(e->recv_buf_seq, 0, sizeof(e->recv_buf_seq));
    memset(e->recv_buf_occupied, 0, sizeof(e->recv_buf_occupied));
    e->send_buf_count = 0;
    e->recv_buf_count = 0;
    e->recv_next_seq = 1;
    e->next_seq = 1;
    e->is_bound = 0;
    e->nospace = 0;
    e->last_ack_seq = 0;
    e->pid = 0;
    memset(&e->src_addr, 0, sizeof(e->src_addr));
    memset(&e->dest_addr, 0, sizeof(e->dest_addr));
    memset(&e->swnd, 0, sizeof(e->swnd));
    memset(&e->rwnd, 0, sizeof(e->rwnd));
    e->is_free = 1;
    should_detach = 1; // detach shared mapping only if this was the last live slot
    for (int i = 0; i < N; i++)
    {
        if (!SM->entries[i].is_free)
        {
            should_detach = 0;
            break;
        }
    }
    pthread_mutex_unlock(&e->local_mtx);
    pthread_mutex_unlock(&SM->global_mtx);
    if (forced_close)
    {
        fprintf(stderr, "k_close: forced close after %d sec on socket=%d\n", KCLOSE_MAX_WAIT_SEC, sockfdslot);
    }
    if (should_detach)
    {
        detach_shm();
    }
    return 0;
}
