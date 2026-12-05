#define _GNU_SOURCE

#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#define DEFAULT_PORT 8080
#define MAX_EVENTS 256
#define CLIENT_BUFFER_SIZE (64U * 1024U)

struct client {
    int fd;
    uint32_t events;
    size_t head;
    size_t length;
    bool peer_closed;
    struct client *previous;
    struct client *next;
    unsigned char buffer[CLIENT_BUFFER_SIZE];
};

static volatile sig_atomic_t running = 1;

static void stop_server(int signal_number)
{
    (void)signal_number;
    running = 0;
}

static int parse_port(const char *text, unsigned long *port)
{
    char *end = NULL;
    errno = 0;
    unsigned long value = strtoul(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' ||
        value == 0 || value > 65535) {
        return -1;
    }
    *port = value;
    return 0;
}

static int create_listener(unsigned short port)
{
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return -1;
    }

    int enabled = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &enabled,
                   sizeof(enabled)) < 0) {
        int saved_errno = errno;
        close(fd);
        errno = saved_errno;
        return -1;
    }

    struct sockaddr_in address = {
        .sin_family = AF_INET,
        .sin_addr.s_addr = htonl(INADDR_ANY),
        .sin_port = htons(port),
    };
    if (bind(fd, (struct sockaddr *)&address, sizeof(address)) < 0 ||
        listen(fd, SOMAXCONN) < 0) {
        int saved_errno = errno;
        close(fd);
        errno = saved_errno;
        return -1;
    }
    return fd;
}

static void insert_client(struct client **clients, struct client *client)
{
    client->previous = NULL;
    client->next = *clients;
    if (*clients != NULL) {
        (*clients)->previous = client;
    }
    *clients = client;
}

static void remove_client(struct client **clients, struct client *client,
                          int epoll_fd)
{
    if (epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client->fd, NULL) < 0 &&
        errno != ENOENT && errno != EBADF) {
        perror("epoll_ctl(DEL client)");
    }
    if (close(client->fd) < 0) {
        perror("close client");
    }
    if (client->previous != NULL) {
        client->previous->next = client->next;
    } else {
        *clients = client->next;
    }
    if (client->next != NULL) {
        client->next->previous = client->previous;
    }
    free(client);
}

static int accept_clients(int listener_fd, int epoll_fd,
                          struct client **clients)
{
    for (;;) {
        int fd = accept4(listener_fd, NULL, NULL,
                         SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return 0;
            }
            return -1;
        }

        int enabled = 1;
        if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &enabled,
                       sizeof(enabled)) < 0) {
            int saved_errno = errno;
            close(fd);
            errno = saved_errno;
            return -1;
        }

        struct client *client = malloc(sizeof(*client));
        if (client == NULL) {
            close(fd);
            return -1;
        }
        client->fd = fd;
        client->events = EPOLLIN | EPOLLRDHUP;
        client->head = 0;
        client->length = 0;
        client->peer_closed = false;
        client->previous = NULL;
        client->next = NULL;

        struct epoll_event event = {
            .events = client->events,
            .data.ptr = client,
        };
        if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &event) < 0) {
            int saved_errno = errno;
            free(client);
            close(fd);
            errno = saved_errno;
            return -1;
        }
        insert_client(clients, client);
    }
}

static int read_client(struct client *client)
{
    while (client->length < CLIENT_BUFFER_SIZE) {
        size_t tail = (client->head + client->length) % CLIENT_BUFFER_SIZE;
        size_t available = CLIENT_BUFFER_SIZE - client->length;
        size_t contiguous = CLIENT_BUFFER_SIZE - tail;
        if (contiguous > available) {
            contiguous = available;
        }

        ssize_t result = recv(client->fd, client->buffer + tail,
                             contiguous, 0);
        if (result > 0) {
            client->length += (size_t)result;
        } else if (result == 0) {
            client->peer_closed = true;
            return 0;
        } else if (errno == EINTR) {
            continue;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return 0;
        } else {
            return -1;
        }
    }
    return 0;
}

static int write_client(struct client *client)
{
    while (client->length > 0) {
        size_t contiguous = CLIENT_BUFFER_SIZE - client->head;
        if (contiguous > client->length) {
            contiguous = client->length;
        }

        ssize_t result = send(client->fd, client->buffer + client->head,
                              contiguous, MSG_NOSIGNAL);
        if (result > 0) {
            client->head = (client->head + (size_t)result) %
                           CLIENT_BUFFER_SIZE;
            client->length -= (size_t)result;
        } else if (result == 0) {
            errno = EPIPE;
            return -1;
        } else if (result < 0 && errno == EINTR) {
            continue;
        } else if (result < 0 &&
                   (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return 0;
        } else {
            return -1;
        }
    }
    return 0;
}

static int update_client_events(int epoll_fd, struct client *client)
{
    uint32_t events = client->peer_closed ? 0 : EPOLLRDHUP;
    if (!client->peer_closed && client->length < CLIENT_BUFFER_SIZE) {
        events |= EPOLLIN;
    }
    if (client->length > 0) {
        events |= EPOLLOUT;
    }
    if (events == client->events) {
        return 0;
    }

    struct epoll_event event = {
        .events = events,
        .data.ptr = client,
    };
    if (epoll_ctl(epoll_fd, EPOLL_CTL_MOD, client->fd, &event) < 0) {
        return -1;
    }
    client->events = events;
    return 0;
}

static bool process_client_event(int epoll_fd, struct client *client,
                                 uint32_t event_flags)
{
    if (event_flags & EPOLLERR) {
        return false;
    }

    if (event_flags & (EPOLLIN | EPOLLRDHUP | EPOLLHUP)) {
        if (read_client(client) < 0) {
            return false;
        }
    }
    if (client->length > 0 && write_client(client) < 0) {
        return false;
    }
    if (client->peer_closed && client->length == 0) {
        return false;
    }
    if (update_client_events(epoll_fd, client) < 0) {
        perror("epoll_ctl(MOD client)");
        return false;
    }
    return true;
}

int main(int argc, char **argv)
{
    unsigned long port = DEFAULT_PORT;
    if (argc > 2 ||
        (argc == 2 && parse_port(argv[1], &port) < 0)) {
        fprintf(stderr, "Usage: %s [port]\n", argv[0]);
        return EXIT_FAILURE;
    }

    int listener_fd = create_listener((unsigned short)port);
    if (listener_fd < 0) {
        perror("create listener");
        return EXIT_FAILURE;
    }
    int epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd < 0) {
        perror("epoll_create1");
        close(listener_fd);
        return EXIT_FAILURE;
    }

    struct epoll_event listener_event = {
        .events = EPOLLIN,
        .data.ptr = NULL,
    };
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listener_fd,
                  &listener_event) < 0) {
        perror("epoll_ctl(ADD listener)");
        close(epoll_fd);
        close(listener_fd);
        return EXIT_FAILURE;
    }

    struct sigaction action = {
        .sa_handler = stop_server,
    };
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGINT, &action, NULL) < 0 ||
        sigaction(SIGTERM, &action, NULL) < 0) {
        perror("sigaction");
        close(epoll_fd);
        close(listener_fd);
        return EXIT_FAILURE;
    }

    struct client *clients = NULL;
    struct epoll_event events[MAX_EVENTS];
    bool failed = false;
    printf("Listening on 0.0.0.0:%lu using epoll\n", port);
    fflush(stdout);

    while (running) {
        int ready = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);
        if (ready < 0) {
            if (errno == EINTR && !running) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            perror("epoll_wait");
            failed = true;
            break;
        }

        for (int i = 0; i < ready; i++) {
            struct client *client = events[i].data.ptr;
            if (client == NULL) {
                if (accept_clients(listener_fd, epoll_fd, &clients) < 0) {
                    perror("accept client");
                    failed = true;
                    running = 0;
                    break;
                }
            } else if (!process_client_event(epoll_fd, client,
                                             events[i].events)) {
                remove_client(&clients, client, epoll_fd);
            }
        }
    }

    while (clients != NULL) {
        struct client *client = clients;
        clients = client->next;
        if (close(client->fd) < 0) {
            perror("close client");
        }
        free(client);
    }
    if (close(epoll_fd) < 0) {
        perror("close epoll");
    }
    if (close(listener_fd) < 0) {
        perror("close listener");
    }
    return failed ? EXIT_FAILURE : EXIT_SUCCESS;
}
