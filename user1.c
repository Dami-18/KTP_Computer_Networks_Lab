/*
=====================================
Mini Project 1 Submission
Name: Damiya Gondha
Roll number: 23CS10021
=====================================
*/

#include "ksocket.h"
#include <stdint.h>

int send_with_retry(int ksfd, const void *buf, size_t len, struct sockaddr_in *dest)
{
	while (1)
	{
		int sent = k_sendto(ksfd, buf, len, 0, (const struct sockaddr *)dest, sizeof(*dest));
		if (sent >= 0)
			return sent;
		if (k_errno == ENOSPACE || k_errno == ENOTBOUND)
		{ // transient: sender queue full or daemon bind not ready yet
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
		printf("Usage: %s <src_ip> <src_port> <dest_ip> <dest_port> <input_file>\n", argv[0]);
		return 1;
	}
	const char *src_ip = argv[1];
	int src_port = atoi(argv[2]);
	const char *dest_ip = argv[3];
	int dest_port = atoi(argv[4]);
	const char *input_path = argv[5];

	FILE *fp = fopen(input_path, "rb");
	if (fp == NULL)
	{
		perror("user1: fopen input");
		return 1;
	}
	if (fseek(fp, 0, SEEK_END) != 0)
	{
		fprintf(stderr, "user1: fseek end");
		fclose(fp);
		return 1;
	}
	long file_size_long = ftell(fp);
	if (fseek(fp, 0, SEEK_SET) != 0)
	{
		perror("user1: fseek set");
		fclose(fp);
		return 1;
	}
	long file_size = file_size_long;
	int ksfd = k_socket(AF_INET, SOCK_KTP, 0);
	if (ksfd < 0)
	{
		fprintf(stderr, "user1: k_socket failed (k_errno=%d)\n", k_errno);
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
		fprintf(stderr, "user1: k_bind failed (k_errno=%d)\n", k_errno);
		fclose(fp);
		k_close(ksfd);
		return 1;
	}

	char frame[APP_FRAME_SIZE];
	memset(frame, 0, sizeof(frame));
	frame[0] = APP_TYPE_META; // first frame advertises total file size
	int n_file_size = htonl(file_size);
	memcpy(frame + 1, &n_file_size, sizeof(n_file_size));

	if (send_with_retry(ksfd, frame, sizeof(frame), &dest_addr) < 0)
	{
		fprintf(stderr, "user1: failed sending metadata (k_errno=%d)\n", k_errno);
		fclose(fp);
		k_close(ksfd);
		return 1;
	}

	int total_payload_sent = 0;
	int data_frames = 0;
	unsigned char data_buf[APP_DATA_BYTES];

	while (1)
	{ // stream file as fixed-size framed DATA packets
		int nread = fread(data_buf, 1, sizeof(data_buf), fp);
		if (nread == 0)
		{
			if (feof(fp))
				break;
			perror("user1: fread");
			fclose(fp);
			k_close(ksfd);
			return 1;
		}

		memset(frame, 0, sizeof(frame));
		frame[0] = APP_TYPE_DATA; // data frame: [type|used_len|payload]
		uint16_t used = htons((uint16_t)nread);
		memcpy(frame + 1, &used, sizeof(used));
		memcpy(frame + 3, data_buf, nread);

		if (send_with_retry(ksfd, frame, sizeof(frame), &dest_addr) < 0)
		{
			fprintf(stderr, "user1: failed sending data frame (k_errno=%d)\n", k_errno);
			fclose(fp);
			k_close(ksfd);
			return 1;
		}

		total_payload_sent += nread;
		data_frames++;
	}
	fclose(fp);
	printf("user1: sent %llu bytes in %llu data frames\n", (unsigned long long)total_payload_sent, (unsigned long long)data_frames);

	if (k_close(ksfd) < 0)
	{
		fprintf(stderr, "user1: k_close failed (k_errno=%d)\n", k_errno);
		return 1;
	}
	return 0;
}
