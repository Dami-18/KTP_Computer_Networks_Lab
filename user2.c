/*
=====================================
Mini Project 1 Submission
Name: Damiya Gondha
Roll number: 23CS10021
=====================================
*/

#include "ksocket.h"
#include <stdint.h>

int recv_with_retry(int ksfd, void *buf, size_t len, struct sockaddr_in *src)
{
	while (1)
	{
		socklen_t src_len = sizeof(*src);
		int n = k_recvfrom(ksfd, buf, len, 0, (struct sockaddr *)src, &src_len);
		if (n >= 0)
			return n;
		if (k_errno == ENOMESSAGE || k_errno == ENOTBOUND)
		{ // transient: no in-order data yet or daemon bind still pending
			usleep(2000);
			continue;
		}
		return -1;
	}
}

int main(int argc, char *argv[])
{
	if (argc != 6)
	{
		printf("Usage: %s <src_ip> <src_port> <dest_ip> <dest_port> <output_file>\n", argv[0]);
		return 1;
	}
	const char *src_ip = argv[1];
	int src_port = atoi(argv[2]);
	const char *dest_ip = argv[3];
	int dest_port = atoi(argv[4]);
	const char *output_path = argv[5];

	FILE *fp = fopen(output_path, "wb");
	if (fp == NULL)
	{
		perror("user2: fopen output");
		return 1;
	}

	int ksfd = k_socket(AF_INET, SOCK_KTP, 0);
	if (ksfd < 0)
	{
		fprintf(stderr, "user2: k_socket failed (k_errno=%d)\n", k_errno);
		fclose(fp);
		return 1;
	}

	struct sockaddr_in src_addr;
	struct sockaddr_in dest_addr;
	memset(&src_addr, 0, sizeof(src_addr));
	memset(&dest_addr, 0, sizeof(dest_addr));
	src_addr.sin_family = AF_INET;
	dest_addr.sin_family = AF_INET;
	src_addr.sin_port = htons(src_port);
	dest_addr.sin_port = htons(dest_port);

	inet_pton(AF_INET, src_ip, &src_addr.sin_addr);
	inet_pton(AF_INET, dest_ip, &dest_addr.sin_addr);

	if (k_bind(ksfd, &src_addr, &dest_addr) < 0)
	{
		fprintf(stderr, "user2: k_bind failed (k_errno=%d)\n", k_errno);
		fclose(fp);
		k_close(ksfd);
		return 1;
	}

	char frame[APP_FRAME_SIZE];
	struct sockaddr_in rx_from;

	int expected_size = 0;
	while (1)
	{ // wait until metadata frame arrives to learn expected output size
		int n = recv_with_retry(ksfd, frame, sizeof(frame), &rx_from);
		if (n < 0)
		{
			fprintf(stderr, "user2: failed receiving metadata (k_errno=%d)\n", k_errno);
			fclose(fp);
			k_close(ksfd);
			return 1;
		}
		if (frame[0] != APP_TYPE_META)
			continue;

		int n_expected_size = 0;
		memcpy(&n_expected_size, frame + 1, sizeof(n_expected_size));
		expected_size = ntohl(n_expected_size); // total payload bytes expected from sender
		break;
	}

	int received_size = 0;
	int data_frames = 0;

	while (received_size < expected_size)
	{ // consume DATA frames until full file length is reconstructed
		int n = recv_with_retry(ksfd, frame, sizeof(frame), &rx_from);
		if (n < 0)
		{
			fprintf(stderr, "user2: failed receiving data frame (k_errno=%d)\n", k_errno);
			fclose(fp);
			k_close(ksfd);
			return 1;
		}

		if (frame[0] != APP_TYPE_DATA)
		{
			continue;
		}

		int used_n = 0;
		memcpy(&used_n, frame + 1, sizeof(used_n));
		int used = ntohs(used_n);
		if (used > APP_DATA_BYTES)
		{ // malformed frame length guard
			continue;
		}
		int remain = expected_size - received_size;
		int to_write = (size_t)used;
		if ((int)to_write > remain)
		{ // never write beyond advertised final file size
			to_write = (size_t)remain;
		}
		if (to_write > 0)
		{
			if (fwrite(frame + 3, 1, to_write, fp) != to_write)
			{
				perror("user2: fwrite");
				fclose(fp);
				k_close(ksfd);
				return 1;
			}
			received_size += (int)to_write;
		}
		data_frames++;
	}
	fclose(fp);
	printf("user2: received %llu bytes in %llu data frames\n", (unsigned long long)received_size, (unsigned long long)data_frames);
	if (k_close(ksfd) < 0)
	{
		fprintf(stderr, "user2: k_close failed (k_errno=%d)\n", k_errno);
		return 1;
	}
	return 0;
}
