// SPDX-License-Identifier: BSD-3-Clause

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <sys/types.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/sendfile.h>
#include <sys/eventfd.h>
#include <libaio.h>
#include <errno.h>
#include <stdbool.h>
#include <time.h>

#include "aws.h"
#include "utils/util.h"
#include "utils/debug.h"
#include "utils/sock_util.h"
#include "utils/w_epoll.h"


/* server socket file descriptor */
static int listenfd;

/* epoll file descriptor */
static int epollfd;


static int aws_on_path_cb(http_parser *p, const char *buf, size_t len)
{
	struct connection *conn = (struct connection *)p->data;

	memcpy(conn->request_path, buf, len);
	conn->request_path[len] = '\0';
	conn->have_path = 1;

	return 0;
}

static void connection_prepare_send_reply_header(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the reply header. */
	char date_buffer[100];
	time_t now = time(NULL);
	struct tm *time = gmtime(&now);

	strftime(date_buffer, sizeof(date_buffer), "%a, %d %b %Y %H:%M:%S GMT", time);
	strcat(conn->send_buffer, "HTTP/1.1 200 OK\r\n");
	strcat(conn->send_buffer, "Date: ");
	strcat(conn->send_buffer, date_buffer);
	strcat(conn->send_buffer, "\r\n");
	strcat(conn->send_buffer, "Server: CelMaiSmekServer/1.0\r\n");
	strcat(conn->send_buffer, "Content-Type: text/html\r\n");
	strcat(conn->send_buffer, "Connection: close\r\n");
	strcat(conn->send_buffer, "It works!\r\n");
	strcat(conn->send_buffer, "\r\n");
	conn->send_len = strlen(conn->send_buffer);
}

static void connection_prepare_send_404(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the 404 header. */
	char date_buffer[100];
	time_t now = time(NULL);
	struct tm *time = gmtime(&now);

	strftime(date_buffer, sizeof(date_buffer), "%a, %d %b %Y %H:%M:%S GMT", time);
	strcat(conn->send_buffer, "HTTP/1.1 404 Not Found\r\n");
	strcat(conn->send_buffer, "Date: ");
	strcat(conn->send_buffer, date_buffer);
	strcat(conn->send_buffer, "\r\n");
	strcat(conn->send_buffer, "Server: CelMaiSmekServer/1.0\r\n");
	strcat(conn->send_buffer, "Content-Type: text/html\r\n");
	strcat(conn->send_buffer, "Connection: close\r\n");
	strcat(conn->send_buffer, "Error 404 Not Found\r\n");
	strcat(conn->send_buffer, "\r\n");
	conn->send_len = strlen(conn->send_buffer);
}


static enum resource_type connection_get_resource_type(struct connection *conn)
{
/* TODO: Get resource type depending on request path/filename. Filename should
 * point to the static or dynamic folder.
 */
	if (conn->have_path) {
		if (strstr(conn->request_path, AWS_REL_STATIC_FOLDER) != NULL)
			return RESOURCE_TYPE_STATIC;
		if (strstr(conn->request_path, AWS_REL_DYNAMIC_FOLDER) != NULL)
			return RESOURCE_TYPE_DYNAMIC;
	}
	return RESOURCE_TYPE_NONE;
}



struct connection *connection_create(int sockfd)
{
	/* TODO: Initialize connection structure on given socket. */
	struct connection *conn = calloc(1, sizeof(struct connection));

	if (conn == NULL) {
		perror("calloc");
		return NULL;
	}
	conn->sockfd = sockfd;
	conn->state = STATE_INITIAL;
	return conn;
}


void connection_start_async_io(struct connection *conn)
{
/* TODO: Start asynchronous operation (read from file).
 * Use io_submit(2) & friends for reading data asynchronously.
 */
	if (conn->file_pos == 0) {
		if (io_setup(4, &conn->ctx) < 0) {
			perror("io_setup");
			return;
		}
	}
	conn->state = STATE_ASYNC_ONGOING;
	struct iocb *iocb = &conn->iocb;

	memset(iocb, 0, sizeof(struct iocb));
	io_set_eventfd(iocb, conn->eventfd);
	io_prep_pread(iocb, conn->fd, conn->send_buffer, BUFSIZ, conn->file_pos);
	conn->file_pos += BUFSIZ;
	conn->piocb[0] = iocb;
	if (io_submit(conn->ctx, 1, conn->piocb) < 0) {
		perror("io_submit");
		io_destroy(conn->ctx);
		return;
	}
}

void connection_remove(struct connection *conn)
{
	/* TODO: Remove connection handler. */
	if (conn->sockfd)
		close(conn->sockfd);
	if (conn->ctx)
		io_destroy(conn->ctx);
	conn->state = STATE_CONNECTION_CLOSED;
	free(conn);
}


void handle_new_connection(void)
{
	/* TODO: Handle a new connection request on the server socket. */
	struct sockaddr_in client_address;
	socklen_t len_address = sizeof(client_address);
	int client_fd;
	/* TODO: Accept new connection. */
	client_fd = accept(listenfd, (struct sockaddr *)&client_address, &len_address);
	if (client_fd < 0) {
		perror("accept");
		return;
	}
	/* TODO: Set socket to be non-blocking. */
	fcntl(client_fd, F_SETFL, O_NONBLOCK);
	/* TODO: Instantiate new connection handler. */
	struct connection *conn = connection_create(client_fd);
	/* TODO: Add socket to epoll. */
	w_epoll_add_ptr_in(epollfd, client_fd, conn);
	/* TODO: Initialize HTTP_REQUEST parser. */
	http_parser_init(&conn->request_parser, HTTP_REQUEST);
}


void receive_data(struct connection *conn)
{
/* TODO: Receive message on socket.
 * Store message in recv_buffer in struct connection.
 */
	bool all_data_still_not_received = true;
	ssize_t bytes_received;
	size_t total_received = 0;

	conn->state = STATE_RECEIVING_DATA;
	while (all_data_still_not_received) {
		bytes_received = recv(conn->sockfd, conn->recv_buffer + total_received, BUFSIZ, 0);
		if (bytes_received <= 0) {
			conn->recv_len = total_received;
			conn->state = STATE_REQUEST_RECEIVED;
			return;
		}
		total_received = bytes_received + total_received;
	}
}

int connection_open_file(struct connection *conn)
{
	/* TODO: Open file and update connection fields. */
	char *filename = conn->request_path + 1;

	conn->fd = open(filename, O_RDONLY);
	if (conn->fd < 0) {
		perror("open");
		return -1;
	}
	return 0;
}

void connection_complete_async_io(struct connection *conn)
{
/* TODO: Complete asynchronous operation; operation returns successfully.
 * Prepare socket for sending.
 */
	struct io_event events[4];
		int num_events = io_getevents(conn->ctx, 1, 4, events, NULL);

		if (num_events < 0) {
			perror("io_getevents");
			conn->state = STATE_CONNECTION_CLOSED;
			connection_remove(conn);
			return;
		}
		if (num_events != 0) {
			conn->state = STATE_SENDING_DATA;
			conn->send_len = 0;
			for (int i = 0; i < num_events; i++)
				conn->send_len = conn->send_len + events[i].res;
		}
}

int parse_header(struct connection *conn)
{
	/* TODO: Parse the HTTP header and extract the file path. */
	/* Use mostly null settings except for on_path callback. */
	http_parser_settings settings_on_path = {
		.on_message_begin = 0,
		.on_header_field = 0,
		.on_header_value = 0,
		.on_path = aws_on_path_cb,
		.on_url = 0,
		.on_fragment = 0,
		.on_query_string = 0,
		.on_body = 0,
		.on_headers_complete = 0,
		.on_message_complete = 0
	};
	conn->request_parser.data = conn;
	http_parser_execute(&conn->request_parser, &settings_on_path, conn->recv_buffer, conn->recv_len);
	return 0;
}


enum connection_state connection_send_static(struct connection *conn)
{
	/* TODO: Send static data using sendfile(2). */
	bool all_data_still_not_sent = true;
	ssize_t bytes_sent;
	size_t total_sent = 0;

	while (all_data_still_not_sent) {
		bytes_sent = sendfile(conn->sockfd, conn->fd, NULL, BUFSIZ);
		if (bytes_sent == -1) {
			perror("sendfile");
			connection_remove(conn);
			return STATE_CONNECTION_CLOSED;
		}
		if (bytes_sent == 0) {
			conn->send_len = total_sent;
			conn->state = STATE_DATA_SENT;
			connection_remove(conn);
			return STATE_DATA_SENT;
		}
		total_sent = bytes_sent + total_sent;
	}

	return STATE_NO_STATE;
}


int connection_send_data(struct connection *conn)
{
/* May be used as a helper function. */
/* TODO: Send as much data as possible from the connection send buffer.
 * Returns the number of bytes sent or -1 if an error occurred
 */
	bool all_data_still_not_sent = true;
	ssize_t bytes_sent;
	size_t total_sent = 0;

	conn->state = STATE_SENDING_DATA;
	while (all_data_still_not_sent) {
		bytes_sent = send(conn->sockfd, conn->send_buffer + total_sent, conn->send_len, 0);
		if (bytes_sent == -1) {
			perror("send");
			conn->state = STATE_CONNECTION_CLOSED;
			connection_remove(conn);
			return -1;
		}
		if (bytes_sent == 0) {
			conn->send_len = total_sent;
			conn->state = STATE_DATA_SENT;
			return total_sent;
		}
		total_sent = bytes_sent + total_sent;
		conn->send_len = conn->send_len - bytes_sent;
	}
	return 0;
}

int connection_send_dynamic(struct connection *conn)
{
/* TODO: Read data asynchronously.
 * Returns 0 on success and -1 on error.
 */
	bool all_data_still_not_read = true;

	conn->state = STATE_SENDING_DATA;
	while (all_data_still_not_read) {
		connection_start_async_io(conn);
		connection_complete_async_io(conn);
		connection_send_data(conn);
		if (conn->send_len == 0)
			break;
	}
	return 0;
}

void handle_input(struct connection *conn)
{
/* TODO: Handle input information: may be a new message or notification of
 * completion of an asynchronous I/O operation.
 */
	switch (conn->state) {
	case STATE_INITIAL:
		receive_data(conn);
		parse_header(conn);
		enum resource_type type = connection_get_resource_type(conn);

		if (type == RESOURCE_TYPE_STATIC) {
			if (connection_open_file(conn) == -1)
				conn->state = STATE_SENDING_404;
			else
				conn->state = STATE_SENDING_HEADER;
			handle_output(conn);
		} else if (type == RESOURCE_TYPE_DYNAMIC) {
			if (connection_open_file(conn) == -1)
				conn->state = STATE_SENDING_404;
			else
				conn->state = STATE_SENDING_DATA;
			handle_output(conn);
		}
		connection_remove(conn);
		break;

	default:
		printf("shouldn't get here %d\n", conn->state);
		break;
	}
}

void handle_output(struct connection *conn)
{
/* TODO: Handle output information: may be a new valid requests or notification of
 * completion of an asynchronous I/O operation or invalid requests.
 */

	switch (conn->state) {
	case STATE_SENDING_HEADER:
		connection_prepare_send_reply_header(conn);
		connection_send_data(conn);
		connection_send_static(conn);
		break;
	case STATE_SENDING_404:
		connection_prepare_send_404(conn);
		connection_send_data(conn);
		break;
	case STATE_SENDING_DATA:
		connection_prepare_send_reply_header(conn);
		connection_send_data(conn);
		connection_send_dynamic(conn);
		break;
	default:
		ERR("Unexpected state\n");
		exit(1);
	}
}

void handle_client(uint32_t event, struct connection *conn)
{
/* TODO: Handle new client. There can be input and output connections.
 * Take care of what happened at the end of a connection.
 */
	if (event % 2 == 1)
		handle_input(conn);
}

int main(void)
{
	/* TODO: Initialize multiplexing. */
	epollfd = w_epoll_create();
	/* TODO: Create server socket. */
	listenfd = tcp_create_listener(AWS_LISTEN_PORT, DEFAULT_LISTEN_BACKLOG);

	/* TODO: Add server socket to epoll object*/
	w_epoll_add_fd_in(epollfd, listenfd);
	/* server main loop */
	while (1) {
		struct epoll_event rev;

		/* TODO: Wait for events. */
		w_epoll_wait_infinite(epollfd, &rev);
/* TODO: Switch event types; consider
 *   - new connection requests (on server socket)
 *   - socket communication (on connection sockets)
 */
		if (listenfd == rev.data.fd && (rev.events % 2 == 1))
			handle_new_connection();
		else
			handle_client(rev.events, rev.data.ptr);
	}
	return 0;
}
