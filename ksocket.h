/*
=====================================
Mini Project 1 Submission
Name: Damiya Gondha
Roll number: 23CS10021
=====================================
*/

#ifndef KSOCKET_H
#define KSOCKET_H

#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/types.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <errno.h>
#include <sys/select.h>
#include <pthread.h>
#include <time.h>

// KTP parameters
#define SOCK_KTP 11
#define T 5                         // timeout for retransmission in seconds
#define P 0.05f                     // drop probability for experiments
#define N 10                        // max number of concurrent KTP sockets (also size of shared memory array)
#define MSG_SIZE 512                // max payload size per message
#define KCLOSE_MAX_WAIT_SEC (4 * T) // max wait time for graceful close before forced close
#define BUFF_SIZE 10                // size of send and receive buffers, also max window size
#define MAX_SEQ 256                 // sequence numbers space

#define SHM_KEY 12937 // shared memory key

// error codes for errno
#define ENOSPACE 201
#define ENOTBOUND 202
#define ENOMESSAGE 203

// message types for KTP header
#define MSGTYPE_DATA 0
#define MSGTYPE_ACK 1
#define MSGTYPE_DUPACK 2

#define SLEEP_INTERVAL (T / 2)
#define SEL_TIMEOUT_SEC 1

// user application level params
#define APP_FRAME_SIZE MSG_SIZE
#define APP_DATA_BYTES (APP_FRAME_SIZE - 3)
#define APP_TYPE_META 0
#define APP_TYPE_DATA 1

// KTP header carried on UDP
typedef struct
{
    int seq_no;
    int msg_type;
    int rwnd_size;
} ktp_header;

typedef struct
{
    ktp_header header;
    char data[MSG_SIZE];
} ktp_message;

typedef struct
{
    int window_size;
    int base;
    int next_to_send;
    int unacked_count;
    int seq_nums[BUFF_SIZE];
    struct timespec last_sent_time;
} swnd;

typedef struct
{
    int window_size;
    int expected_seq;
} rwnd;

typedef struct
{
    int is_free;
    pid_t pid;
    int udp_sockfd;
    int is_bound;

    struct sockaddr_in src_addr;
    struct sockaddr_in dest_addr;

    /* send_buf_state: 0 = free slot,
     * 1 = queued for sending by daemon,
     * 2 = sent but unACKed
     * send_buf_seq: sequence number of message in corresponding slot of send_buf
     * send_buf_count: number of occupied slots in send_buf
     * next_seq: next sequence number to use for new messages, maps to deterministic slot in send_buf
     */
    char send_buf[BUFF_SIZE][MSG_SIZE];
    int send_buf_seq[BUFF_SIZE];
    int send_buf_state[BUFF_SIZE];
    int send_buf_count;
    int next_seq;

    /*
     * recv_buf_occupied: 0 = free slot, 1 = occupied by message with seq in recv_buf_seq
     * recv_buf_seq: sequence number of message in corresponding slot of recv_buf
     * recv_buf_count: number of occupied slots in recv_buf
     * recv_next_seq: next expected sequence number for in-order delivery, maps to deterministic slot
     */
    char recv_buf[BUFF_SIZE][MSG_SIZE];
    int recv_buf_seq[BUFF_SIZE];
    int recv_buf_occupied[BUFF_SIZE];
    int recv_buf_count;
    int recv_next_seq;

    swnd swnd;
    rwnd rwnd;

    /*
     * nospace: flag set by receiver when rwnd=0 to trigger dup-ACKs on free
     * last_ack_seq: last ACKed sequence number, used to generate ACKs and for rwnd updates
     */
    int nospace;
    int last_ack_seq;

    // local mutex to protect fields of this entry
    pthread_mutex_t local_mtx;
} ktp_socket_entry;

typedef struct
{
    // global mutex to protect shared memory SM across clients
    pthread_mutex_t global_mtx;
    // shared array of socket entries
    ktp_socket_entry entries[N];
} ktp_sockets;

extern ktp_sockets *SM;
extern int k_errno;

int k_socket(int domain, int type, int protocol);
int k_bind(int sockfd, struct sockaddr_in *src_addr, struct sockaddr_in *dest_addr);
int k_sendto(int sockfd, const void *buf, size_t len, int flags, const struct sockaddr *dest_addr, socklen_t addrlen);
int k_recvfrom(int sockfd, void *buf, size_t len, int flags, struct sockaddr *src_addr, socklen_t *addrlen);
int k_close(int sockfd);
int dropMessage(float p);

#endif