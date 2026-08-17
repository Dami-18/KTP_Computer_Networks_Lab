/*
=====================================
Mini Project 1 Submission
Name: Damiya Gondha
Roll number: 23CS10021
=====================================
*/

#define _POSIX_C_SOURCE 199309L
#include "ksocket.h"
#include <signal.h>

ktp_sockets *shm = NULL;

// is seq s within the window [expected, expected + wsize) in circular seq space
int seq_in_window(int s, int expected, int wsize)
{
    if (wsize <= 0)
        return 0;
    int d = (s - expected + MAX_SEQ - 1) % (MAX_SEQ - 1); // distance from expected to s
    return d < wsize;
}

// circular distance from sequence a to b in [0, MAX_SEQ-2]
int seq_distance(int a, int b)
{
    return (b - a + MAX_SEQ - 1) % (MAX_SEQ - 1);
}

// create and send an ACK packet
void send_ack(int udp_fd, struct sockaddr_in *dest, int ack_seq, int rwnd_size, int msg_type)
{
    ktp_header hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.seq_no = ack_seq;
    hdr.msg_type = msg_type;
    hdr.rwnd_size = rwnd_size;
    sendto(udp_fd, &hdr, sizeof(hdr), 0, (struct sockaddr *)dest, sizeof(*dest));
}

int clamp_window(int w)
{ // Ensure rwnd fits in header field and is non-negative
    if (w < 0)
        return 0;
    if (w > BUFF_SIZE)
        return BUFF_SIZE;
    return w;
}

void send_window_reopen_dupacks(void)
{ // When a slot in the receive buffer frees up, send a duplicate ACK to trigger sender retransmission if it was stalled for lack of rwnd space
    for (int i = 0; i < N; i++)
    {
        ktp_socket_entry *e = &shm->entries[i];
        pthread_mutex_lock(&e->local_mtx);
        if (!e->is_free && e->is_bound && e->udp_sockfd >= 0 && e->nospace && e->rwnd.window_size > 0)
        {
            int udp_fd = e->udp_sockfd;
            int ack_seq = e->last_ack_seq;
            int rw = e->rwnd.window_size;
            struct sockaddr_in dest = e->dest_addr;
            pthread_mutex_unlock(&e->local_mtx);
            send_ack(udp_fd, &dest, ack_seq, rw, MSGTYPE_DUPACK); // notify sender that window opened again
        }
        else
        {
            pthread_mutex_unlock(&e->local_mtx);
        }
    }
}

void reclaim_closed_entries(void)
{
    for (int i = 0; i < N; i++)
    {
        ktp_socket_entry *e = &shm->entries[i];
        pthread_mutex_lock(&e->local_mtx);
        if (e->is_free && e->udp_sockfd >= 0)
        { // close daemon fd for slots released by clients
            close(e->udp_sockfd);
            e->udp_sockfd = -1;
            e->is_bound = 0;
            memset(&e->src_addr, 0, sizeof(e->src_addr));
            memset(&e->dest_addr, 0, sizeof(e->dest_addr));
        }
        pthread_mutex_unlock(&e->local_mtx);
    }
}

/*
 * Thread R handles receiving packets on active UDP sockets.
 * It creates/binds UDP sockets when needed and waits using select().
 * It processes DATA/ACK/DUPACK packets and updates shared buffers/windows.
 */
void *thread_R(void *arg)
{
    (void)arg;
    while (1)
    {
        reclaim_closed_entries(); // housekeeping before polling

        fd_set readfds;
        FD_ZERO(&readfds);
        int maxfd = -1;
        // build fd_set for active KTP entries
        for (int i = 0; i < N; i++)
        {
            ktp_socket_entry *e = &shm->entries[i];
            pthread_mutex_lock(&e->local_mtx);
            if (!e->is_free && e->is_bound)
            {
                if (e->udp_sockfd < 0)
                {
                    int ksockfd = socket(AF_INET, SOCK_DGRAM, 0);
                    if (ksockfd >= 0)
                    {
                        int reuse = 1;
                        setsockopt(ksockfd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
                        if (bind(ksockfd, (struct sockaddr *)&e->src_addr, sizeof(e->src_addr)) == 0)
                        {
                            e->udp_sockfd = ksockfd;
                        }
                        else
                        {
                            perror("thread_R: bind");
                            close(ksockfd);
                        }
                    }
                    else
                    {
                        perror("thread_R: socket");
                    }
                }
                if (e->udp_sockfd >= 0)
                {
                    FD_SET(e->udp_sockfd, &readfds);
                    if (e->udp_sockfd > maxfd)
                        maxfd = e->udp_sockfd;
                }
            }
            pthread_mutex_unlock(&e->local_mtx);
        }
        struct timeval tv = {SEL_TIMEOUT_SEC, 0};
        int ready = (maxfd >= 0) ? select(maxfd + 1, &readfds, NULL, NULL, &tv) : (sleep(SEL_TIMEOUT_SEC), 0); // keep periodic wakeups even if no sockets yet
        if (ready < 0)
        {
            perror("thread_R: select");
            continue;
        }
        if (ready == 0)
        {
            send_window_reopen_dupacks();
            continue;
        }

        // process each socket that has data ready
        for (int i = 0; i < N; i++)
        {
            ktp_socket_entry *e = &shm->entries[i];
            pthread_mutex_lock(&e->local_mtx);
            if (e->is_free || !e->is_bound || e->udp_sockfd < 0 || !FD_ISSET(e->udp_sockfd, &readfds))
            {
                pthread_mutex_unlock(&e->local_mtx);
                continue;
            }
            int udp_fd = e->udp_sockfd;
            pthread_mutex_unlock(&e->local_mtx);

            ktp_message msg;
            struct sockaddr_in src_addr;
            socklen_t slen = sizeof(src_addr);
            int n = recvfrom(udp_fd, &msg, sizeof(msg), 0, (struct sockaddr *)&src_addr, &slen);
            if (n < 0)
            {
                perror("thread_R: recvfrom");
                continue;
            }
            if (n < (int)sizeof(ktp_header))
                continue;
            // simulate network drop
            if (dropMessage(P))
                continue; // loss simulation for experiments

            pthread_mutex_lock(&e->local_mtx);
            int entry_still_valid = (!e->is_free) && e->is_bound && (e->udp_sockfd == udp_fd);
            int sender_matches = (src_addr.sin_addr.s_addr == e->dest_addr.sin_addr.s_addr) && (src_addr.sin_port == e->dest_addr.sin_port);
            pthread_mutex_unlock(&e->local_mtx);
            if (!entry_still_valid || !sender_matches)
            {
                continue;
            }

            int msg_type = msg.header.msg_type;

            // DATA message
            if (msg_type == MSGTYPE_DATA)
            {
                if (n < (int)sizeof(ktp_message))
                    continue;
                int seq = msg.header.seq_no;
                pthread_mutex_lock(&e->local_mtx);

                if (e->nospace && e->rwnd.window_size > 0)
                {
                    e->nospace = 0;
                }

                // O(1) duplicate detection: slot for seq s is s % BUFF_SIZE
                int slot = seq % BUFF_SIZE;
                if (e->recv_buf_occupied[slot] && e->recv_buf_seq[slot] == seq)
                {
                    // already received - re-ACK cumulative state (helps recover lost ACKs)
                    int ack_seq = e->last_ack_seq;
                    int rw = e->rwnd.window_size;
                    struct sockaddr_in dest = e->dest_addr;
                    pthread_mutex_unlock(&e->local_mtx);
                    send_ack(udp_fd, &dest, ack_seq, rw, MSGTYPE_ACK);
                    continue;
                }

                // out-of-window check
                if (!seq_in_window(seq, e->rwnd.expected_seq, e->rwnd.window_size))
                {
                    pthread_mutex_unlock(&e->local_mtx);
                    continue;
                }

                int was_in_order = (seq == e->rwnd.expected_seq); // cumulative ACK only advances for in-order data

                // store payload in recv buffer
                memcpy(e->recv_buf[slot], msg.data, MSG_SIZE);
                e->recv_buf_seq[slot] = seq;
                e->recv_buf_occupied[slot] = 1;

                if (was_in_order)
                {
                    // advance expected_seq over all consecutively buffered messages
                    while (1)
                    {
                        int ns = e->rwnd.expected_seq % BUFF_SIZE;
                        if (!e->recv_buf_occupied[ns] || e->recv_buf_seq[ns] != e->rwnd.expected_seq)
                            break;
                        e->recv_buf_count++;
                        e->last_ack_seq = e->rwnd.expected_seq;
                        e->rwnd.expected_seq = (e->rwnd.expected_seq % (MAX_SEQ - 1)) + 1;
                    }
                }

                // update rwnd: free space = BUFF_SIZE - occupied slots
                int in_use = 0;
                for (int j = 0; j < BUFF_SIZE; j++)
                {
                    if (e->recv_buf_occupied[j])
                        in_use++;
                }
                e->rwnd.window_size = BUFF_SIZE - in_use;

                int ack_seq = e->last_ack_seq;
                int rw = e->rwnd.window_size;
                struct sockaddr_in dest = e->dest_addr;
                if (rw == 0)
                    e->nospace = 1; // buffer full - flag for dup-ACK on free
                pthread_mutex_unlock(&e->local_mtx);

                // only in-order delivery triggers an ACK; out-of-order is silently buffered
                if (was_in_order)
                    send_ack(udp_fd, &dest, ack_seq, rw, MSGTYPE_ACK);

                // ACK message
            }
            else if (msg_type == MSGTYPE_ACK)
            {
                int ack_seq = msg.header.seq_no;
                int new_wsize = clamp_window(msg.header.rwnd_size);
                pthread_mutex_lock(&e->local_mtx);

                int ack_dist = seq_distance(e->swnd.base, ack_seq);
                int ack_is_fresh = (e->swnd.unacked_count > 0) && (ack_dist < e->swnd.unacked_count); // ignore stale/out-of-window ACKs

                if (ack_is_fresh)
                {
                    // cumulative ACK: free all sent slots from base..ack_seq
                    for (int j = 0; j < BUFF_SIZE; j++)
                    {
                        if (e->send_buf_state[j] != 2)
                            continue;
                        int s_dist = seq_distance(e->swnd.base, e->send_buf_seq[j]);
                        if (s_dist <= ack_dist)
                        {
                            e->send_buf_state[j] = 0;
                            e->send_buf_count--;
                        }
                    }

                    // slide base to next unacked sequence
                    e->swnd.base = (ack_seq % (MAX_SEQ - 1)) + 1;
                }

                // always honor advertised receiver window size
                e->swnd.window_size = new_wsize; // update from piggybacked rwnd

                // recount unacked messages
                int unacked = 0;
                for (int j = 0; j < BUFF_SIZE; j++)
                    if (e->send_buf_state[j] == 2)
                        unacked++;
                e->swnd.unacked_count = unacked;

                pthread_mutex_unlock(&e->local_mtx);

                // DUPACK message: just update swnd size
            }
            else if (msg_type == MSGTYPE_DUPACK)
            {
                pthread_mutex_lock(&e->local_mtx);
                e->swnd.window_size = clamp_window(msg.header.rwnd_size);
                pthread_mutex_unlock(&e->local_mtx);
            }
        }

        // handle window reopen notification even under continuous traffic
        send_window_reopen_dupacks(); // also runs under heavy traffic, not just on select timeout
    }
    return NULL;
}

/*
 * Thread S handles outgoing transmission work.
 * It retransmits unacked packets after timeout T.
 * It also sends newly queued messages when sender window allows.
 */
void *thread_S(void *arg)
{
    (void)arg;
    while (1)
    {
        sleep(SLEEP_INTERVAL);

        struct timespec now;
        clock_gettime(CLOCK_MONOTONIC, &now);

        for (int i = 0; i < N; i++)
        {
            ktp_socket_entry *e = &shm->entries[i];
            pthread_mutex_lock(&e->local_mtx);

            if (e->is_free || !e->is_bound || e->udp_sockfd < 0)
            {
                pthread_mutex_unlock(&e->local_mtx);
                continue;
            }

            // check T-second timeout for unacked messages
            double elapsed = (now.tv_sec - e->swnd.last_sent_time.tv_sec) + (now.tv_nsec - e->swnd.last_sent_time.tv_nsec) / 1e9;
            if (elapsed >= T && e->swnd.unacked_count > 0)
            { // retransmit current in-flight window
                // retransmit all state==2 messages
                for (int j = 0; j < BUFF_SIZE; j++)
                {
                    if (e->send_buf_state[j] != 2)
                        continue;
                    ktp_message msg;
                    memset(&msg, 0, sizeof(msg));
                    msg.header.seq_no = e->send_buf_seq[j];
                    msg.header.msg_type = MSGTYPE_DATA;
                    memcpy(msg.data, e->send_buf[j], MSG_SIZE);
                    sendto(e->udp_sockfd, &msg, sizeof(msg), 0,
                           (struct sockaddr *)&e->dest_addr, sizeof(e->dest_addr));
                }
                clock_gettime(CLOCK_MONOTONIC, &e->swnd.last_sent_time);
            }

            // send pending (state==1) messages that fit within swnd
            while (e->swnd.unacked_count < e->swnd.window_size)
            { // push queued messages while receiver window allows
                // find the slot whose seq == next_to_send and is unsent
                int found = 0;
                for (int j = 0; j < BUFF_SIZE; j++)
                {
                    if (e->send_buf_state[j] == 1 && e->send_buf_seq[j] == e->swnd.next_to_send)
                    {
                        ktp_message msg;
                        memset(&msg, 0, sizeof(msg));
                        msg.header.seq_no = e->swnd.next_to_send;
                        msg.header.msg_type = MSGTYPE_DATA;
                        memcpy(msg.data, e->send_buf[j], MSG_SIZE);
                        sendto(e->udp_sockfd, &msg, sizeof(msg), 0,
                               (struct sockaddr *)&e->dest_addr, sizeof(e->dest_addr));
                        e->send_buf_state[j] = 2; // mark as sent but unACKed
                        e->swnd.seq_nums[e->swnd.unacked_count] = e->swnd.next_to_send;
                        e->swnd.unacked_count++;
                        e->swnd.next_to_send = (e->swnd.next_to_send % (MAX_SEQ - 1)) + 1;
                        clock_gettime(CLOCK_MONOTONIC, &e->swnd.last_sent_time);
                        found = 1;
                        break;
                    }
                }
                if (!found)
                    break; // no more unsent messages in sequence
            }

            pthread_mutex_unlock(&e->local_mtx);
        }
    }
    return NULL;
}

/*
 * Thread G is a garbage collector for shared socket entries.
 * It checks whether the owner process is still alive.
 * If a process died, it closes resources and resets that entry.
 */
void *thread_G(void *arg)
{
    (void)arg;
    while (1)
    {
        sleep(2);
        for (int i = 0; i < N; i++)
        {
            ktp_socket_entry *e = &shm->entries[i];
            pthread_mutex_lock(&shm->global_mtx);
            pthread_mutex_lock(&e->local_mtx);
            if (!e->is_free && e->pid > 0 && kill(e->pid, 0) < 0)
            { // owner process died, reclaim slot
                if (e->udp_sockfd >= 0)
                {
                    close(e->udp_sockfd);
                }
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
                e->udp_sockfd = -1;
                memset(&e->src_addr, 0, sizeof(e->src_addr));
                memset(&e->dest_addr, 0, sizeof(e->dest_addr));
                memset(&e->swnd, 0, sizeof(e->swnd));
                memset(&e->rwnd, 0, sizeof(e->rwnd));
                e->is_free = 1;
            }
            pthread_mutex_unlock(&e->local_mtx);
            pthread_mutex_unlock(&shm->global_mtx);
        }
    }
    return NULL;
}

int main(void)
{
    srand((unsigned int)(time(NULL) ^ getpid()));

    int shmid = shmget(SHM_KEY, sizeof(ktp_sockets), IPC_CREAT | 0777);
    if (shmid < 0)
    {
        perror("initsocket: shmget");
        exit(1);
    }
    shm = (ktp_sockets *)shmat(shmid, NULL, 0);
    if (shm == (ktp_sockets *)-1)
    {
        perror("initsocket: shmat");
        exit(1);
    }
    pthread_mutexattr_t mtxattr;
    pthread_mutexattr_init(&mtxattr);
    pthread_mutexattr_setpshared(&mtxattr, PTHREAD_PROCESS_SHARED);
    pthread_mutex_init(&shm->global_mtx, &mtxattr);

    // Initialize all socket entries
    for (int i = 0; i < N; i++)
    {
        ktp_socket_entry *e = &shm->entries[i];
        pthread_mutex_init(&e->local_mtx, &mtxattr);
        e->is_free = 1;
        e->pid = 0;
        e->udp_sockfd = -1;
        e->is_bound = 0;
        e->send_buf_count = 0;
        e->recv_buf_count = 0;
        e->recv_next_seq = 1;
        e->next_seq = 1;
        e->nospace = 0;
        e->last_ack_seq = 0;
        memset(e->send_buf, 0, sizeof(e->send_buf));
        memset(e->send_buf_seq, 0, sizeof(e->send_buf_seq));
        memset(e->send_buf_state, 0, sizeof(e->send_buf_state));
        memset(e->recv_buf, 0, sizeof(e->recv_buf));
        memset(e->recv_buf_seq, 0, sizeof(e->recv_buf_seq));
        memset(e->recv_buf_occupied, 0, sizeof(e->recv_buf_occupied));
        memset(&e->src_addr, 0, sizeof(e->src_addr));
        memset(&e->dest_addr, 0, sizeof(e->dest_addr));
        memset(&e->swnd, 0, sizeof(e->swnd));
        memset(&e->rwnd, 0, sizeof(e->rwnd));
    }
    pthread_mutexattr_destroy(&mtxattr);

    // Start Thread R, Thread S and Thread G in the init process
    pthread_t tidR, tidS, tidG;
    if (pthread_create(&tidR, NULL, thread_R, NULL) != 0)
    {
        perror("initsocket: pthread_create R");
        exit(1);
    }
    if (pthread_create(&tidS, NULL, thread_S, NULL) != 0)
    {
        perror("initsocket: pthread_create S");
        exit(1);
    }
    if (pthread_create(&tidG, NULL, thread_G, NULL) != 0)
    {
        perror("initsocket: pthread_create G");
        exit(1);
    }

    pthread_join(tidR, NULL);
    pthread_join(tidS, NULL);
    pthread_join(tidG, NULL);

    // Clean up on shutdown
    shmdt(shm);
    shmctl(shmid, IPC_RMID, NULL);
    return 0;
}