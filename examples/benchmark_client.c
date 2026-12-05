#define _GNU_SOURCE

#include <errno.h>
#include <inttypes.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define DEFAULT_HOST "127.0.0.1"
#define DEFAULT_PORT "8080"
#define DEFAULT_DURATION_SECONDS 10
#define DEFAULT_CLIENTS 1
#define DEFAULT_MESSAGE_SIZE 64
#define MAX_CLIENTS 256
#define MAX_MESSAGE_SIZE (1024U * 1024U)

struct benchmark {
    pthread_mutex_t mutex;
    pthread_cond_t condition;
    size_t ready;
    bool start;
    bool abort;
    struct timespec deadline;
    const struct addrinfo *addresses;
    const unsigned char *payload;
    size_t message_size;
};

struct worker {
    struct benchmark *benchmark;
    uint64_t operations;
    uint64_t total_latency_ns;
    uint64_t min_latency_ns;
    uint64_t max_latency_ns;
    int error;
};

static int parse_number(const char *text, unsigned long minimum,
                        unsigned long maximum, unsigned long *result)
{
    char *end = NULL;
    errno = 0;
    unsigned long value = strtoul(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' ||
        value < minimum || value > maximum) {
        return -1;
    }
    *result = value;
    return 0;
}

static int connect_to_server(const struct addrinfo *addresses)
{
    int last_error = ECONNREFUSED;
    for (const struct addrinfo *address = addresses;
         address != NULL; address = address->ai_next) {
        int fd = socket(address->ai_family,
                        address->ai_socktype | SOCK_CLOEXEC,
                        address->ai_protocol);
        if (fd < 0) {
            last_error = errno;
            continue;
        }

        int enabled = 1;
        if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &enabled,
                       sizeof(enabled)) < 0) {
            last_error = errno;
            close(fd);
            continue;
        }

        struct timeval timeout = {.tv_sec = 5, .tv_usec = 0};
        if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout,
                       sizeof(timeout)) < 0 ||
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout,
                       sizeof(timeout)) < 0) {
            last_error = errno;
            close(fd);
            continue;
        }

        if (connect(fd, address->ai_addr, address->ai_addrlen) == 0) {
            return fd;
        }
        last_error = errno;
        close(fd);
    }

    errno = last_error;
    return -1;
}

static int send_all(int fd, const unsigned char *data, size_t length)
{
    size_t sent = 0;
    while (sent < length) {
        ssize_t result = send(fd, data + sent, length - sent, MSG_NOSIGNAL);
        if (result > 0) {
            sent += (size_t)result;
        } else if (result < 0 && errno == EINTR) {
            continue;
        } else {
            if (result == 0) {
                errno = EPIPE;
            }
            return -1;
        }
    }
    return 0;
}

static int receive_all(int fd, unsigned char *data, size_t length)
{
    size_t received = 0;
    while (received < length) {
        ssize_t result = recv(fd, data + received, length - received, 0);
        if (result > 0) {
            received += (size_t)result;
        } else if (result < 0 && errno == EINTR) {
            continue;
        } else {
            if (result == 0) {
                errno = ECONNRESET;
            }
            return -1;
        }
    }
    return 0;
}

static int timespec_compare(const struct timespec *left,
                            const struct timespec *right)
{
    if (left->tv_sec != right->tv_sec) {
        return left->tv_sec < right->tv_sec ? -1 : 1;
    }
    if (left->tv_nsec != right->tv_nsec) {
        return left->tv_nsec < right->tv_nsec ? -1 : 1;
    }
    return 0;
}

static uint64_t elapsed_nanoseconds(const struct timespec *start,
                                    const struct timespec *end)
{
    int64_t seconds = (int64_t)(end->tv_sec - start->tv_sec);
    int64_t nanoseconds = (int64_t)(end->tv_nsec - start->tv_nsec);
    if (nanoseconds < 0) {
        seconds--;
        nanoseconds += INT64_C(1000000000);
    }
    return (uint64_t)seconds * UINT64_C(1000000000) +
           (uint64_t)nanoseconds;
}

static void *run_worker(void *argument)
{
    struct worker *worker = argument;
    struct benchmark *benchmark = worker->benchmark;
    int fd = connect_to_server(benchmark->addresses);
    if (fd < 0) {
        worker->error = errno;
    }

    unsigned char *response = malloc(benchmark->message_size);
    if (response == NULL && worker->error == 0) {
        worker->error = ENOMEM;
    }

    int lock_error = pthread_mutex_lock(&benchmark->mutex);
    if (lock_error != 0) {
        worker->error = lock_error;
        if (fd >= 0) {
            close(fd);
        }
        free(response);
        return NULL;
    }

    benchmark->ready++;
    pthread_cond_broadcast(&benchmark->condition);
    while (!benchmark->start && !benchmark->abort) {
        int wait_error = pthread_cond_wait(&benchmark->condition,
                                           &benchmark->mutex);
        if (wait_error != 0) {
            worker->error = wait_error;
            benchmark->abort = true;
            pthread_cond_broadcast(&benchmark->condition);
            break;
        }
    }
    bool should_run = benchmark->start && !benchmark->abort;
    pthread_mutex_unlock(&benchmark->mutex);

    if (!should_run || worker->error != 0) {
        if (fd >= 0 && close(fd) < 0) {
            perror("close benchmark socket");
        }
        free(response);
        return NULL;
    }

    for (;;) {
        struct timespec operation_start;
        struct timespec operation_end;
        if (clock_gettime(CLOCK_MONOTONIC, &operation_start) < 0) {
            worker->error = errno;
            break;
        }
        if (timespec_compare(&operation_start, &benchmark->deadline) >= 0) {
            break;
        }
        if (send_all(fd, benchmark->payload, benchmark->message_size) < 0 ||
            receive_all(fd, response, benchmark->message_size) < 0) {
            worker->error = errno;
            break;
        }
        if (memcmp(response, benchmark->payload,
                   benchmark->message_size) != 0) {
            worker->error = EPROTO;
            break;
        }
        if (clock_gettime(CLOCK_MONOTONIC, &operation_end) < 0) {
            worker->error = errno;
            break;
        }

        uint64_t latency = elapsed_nanoseconds(&operation_start,
                                               &operation_end);
        worker->operations++;
        worker->total_latency_ns += latency;
        if (worker->operations == 1 || latency < worker->min_latency_ns) {
            worker->min_latency_ns = latency;
        }
        if (latency > worker->max_latency_ns) {
            worker->max_latency_ns = latency;
        }
    }

    if (close(fd) < 0) {
        perror("close benchmark socket");
    }
    free(response);
    return NULL;
}

int main(int argc, char **argv)
{
    if (argc > 6) {
        fprintf(stderr,
                "Usage: %s [host [port [seconds [clients [message_size]]]]]\n",
                argv[0]);
        return EXIT_FAILURE;
    }

    const char *host = argc > 1 ? argv[1] : DEFAULT_HOST;
    const char *port = argc > 2 ? argv[2] : DEFAULT_PORT;
    unsigned long duration = DEFAULT_DURATION_SECONDS;
    unsigned long clients = DEFAULT_CLIENTS;
    unsigned long message_size = DEFAULT_MESSAGE_SIZE;
    if ((argc > 3 &&
         parse_number(argv[3], 1, 3600, &duration) < 0) ||
        (argc > 4 &&
         parse_number(argv[4], 1, MAX_CLIENTS, &clients) < 0) ||
        (argc > 5 &&
         parse_number(argv[5], 1, MAX_MESSAGE_SIZE, &message_size) < 0)) {
        fprintf(stderr,
                "seconds must be 1..3600, clients 1..%d, and message_size 1..%u\n",
                MAX_CLIENTS, MAX_MESSAGE_SIZE);
        return EXIT_FAILURE;
    }

    unsigned long port_number;
    if (parse_number(port, 1, 65535, &port_number) < 0) {
        fprintf(stderr, "Invalid TCP port: %s\n", port);
        return EXIT_FAILURE;
    }

    struct addrinfo hints = {
        .ai_family = AF_UNSPEC,
        .ai_socktype = SOCK_STREAM,
        .ai_protocol = IPPROTO_TCP,
    };
    struct addrinfo *addresses = NULL;
    int address_error = getaddrinfo(host, port, &hints, &addresses);
    if (address_error != 0) {
        fprintf(stderr, "getaddrinfo: %s\n", gai_strerror(address_error));
        return EXIT_FAILURE;
    }

    unsigned char *payload = malloc(message_size);
    struct worker *workers = calloc(clients, sizeof(*workers));
    pthread_t *threads = calloc(clients, sizeof(*threads));
    if (payload == NULL || workers == NULL || threads == NULL) {
        perror("allocate benchmark data");
        free(payload);
        free(workers);
        free(threads);
        freeaddrinfo(addresses);
        return EXIT_FAILURE;
    }
    for (size_t i = 0; i < message_size; i++) {
        payload[i] = (unsigned char)(i % 251U + 1U);
    }

    struct benchmark benchmark = {
        .addresses = addresses,
        .payload = payload,
        .message_size = message_size,
    };
    int init_error = pthread_mutex_init(&benchmark.mutex, NULL);
    if (init_error != 0) {
        fprintf(stderr, "pthread_mutex_init: %s\n", strerror(init_error));
        free(payload);
        free(workers);
        free(threads);
        freeaddrinfo(addresses);
        return EXIT_FAILURE;
    }
    init_error = pthread_cond_init(&benchmark.condition, NULL);
    if (init_error != 0) {
        fprintf(stderr, "pthread_cond_init: %s\n", strerror(init_error));
        pthread_mutex_destroy(&benchmark.mutex);
        free(payload);
        free(workers);
        free(threads);
        freeaddrinfo(addresses);
        return EXIT_FAILURE;
    }

    size_t created = 0;
    for (; created < clients; created++) {
        workers[created].benchmark = &benchmark;
        int create_error = pthread_create(&threads[created], NULL,
                                          run_worker, &workers[created]);
        if (create_error != 0) {
            fprintf(stderr, "pthread_create: %s\n", strerror(create_error));
            break;
        }
    }

    if (created != clients) {
        pthread_mutex_lock(&benchmark.mutex);
        benchmark.abort = true;
        pthread_cond_broadcast(&benchmark.condition);
        pthread_mutex_unlock(&benchmark.mutex);
        for (size_t i = 0; i < created; i++) {
            pthread_join(threads[i], NULL);
        }
        pthread_cond_destroy(&benchmark.condition);
        pthread_mutex_destroy(&benchmark.mutex);
        free(payload);
        free(workers);
        free(threads);
        freeaddrinfo(addresses);
        return EXIT_FAILURE;
    }

    pthread_mutex_lock(&benchmark.mutex);
    while (benchmark.ready < clients && !benchmark.abort) {
        int wait_error = pthread_cond_wait(&benchmark.condition,
                                           &benchmark.mutex);
        if (wait_error != 0) {
            fprintf(stderr, "pthread_cond_wait: %s\n", strerror(wait_error));
            benchmark.abort = true;
        }
    }

    bool worker_failed = false;
    for (size_t i = 0; i < clients; i++) {
        if (workers[i].error != 0) {
            fprintf(stderr, "client %zu setup failed: %s\n", i,
                    strerror(workers[i].error));
            worker_failed = true;
        }
    }
    if (worker_failed || benchmark.abort) {
        benchmark.abort = true;
        pthread_cond_broadcast(&benchmark.condition);
        pthread_mutex_unlock(&benchmark.mutex);
        for (size_t i = 0; i < clients; i++) {
            pthread_join(threads[i], NULL);
        }
        pthread_cond_destroy(&benchmark.condition);
        pthread_mutex_destroy(&benchmark.mutex);
        free(payload);
        free(workers);
        free(threads);
        freeaddrinfo(addresses);
        return EXIT_FAILURE;
    }

    struct timespec start_time;
    if (clock_gettime(CLOCK_MONOTONIC, &start_time) < 0) {
        perror("clock_gettime");
        benchmark.abort = true;
        pthread_cond_broadcast(&benchmark.condition);
        pthread_mutex_unlock(&benchmark.mutex);
        for (size_t i = 0; i < clients; i++) {
            pthread_join(threads[i], NULL);
        }
        pthread_cond_destroy(&benchmark.condition);
        pthread_mutex_destroy(&benchmark.mutex);
        free(payload);
        free(workers);
        free(threads);
        freeaddrinfo(addresses);
        return EXIT_FAILURE;
    }
    benchmark.deadline = start_time;
    benchmark.deadline.tv_sec += (time_t)duration;
    benchmark.start = true;
    pthread_cond_broadcast(&benchmark.condition);
    pthread_mutex_unlock(&benchmark.mutex);

    for (size_t i = 0; i < clients; i++) {
        int join_error = pthread_join(threads[i], NULL);
        if (join_error != 0) {
            fprintf(stderr, "pthread_join: %s\n", strerror(join_error));
            worker_failed = true;
        }
        if (workers[i].error != 0) {
            fprintf(stderr, "client %zu failed: %s\n", i,
                    strerror(workers[i].error));
            worker_failed = true;
        }
    }

    struct timespec end_time;
    if (clock_gettime(CLOCK_MONOTONIC, &end_time) < 0) {
        perror("clock_gettime");
        worker_failed = true;
        end_time = start_time;
    }

    uint64_t total_operations = 0;
    uint64_t total_latency_ns = 0;
    uint64_t min_latency_ns = 0;
    uint64_t max_latency_ns = 0;
    for (size_t i = 0; i < clients; i++) {
        total_operations += workers[i].operations;
        total_latency_ns += workers[i].total_latency_ns;
        if (workers[i].operations > 0 &&
            (min_latency_ns == 0 ||
             workers[i].min_latency_ns < min_latency_ns)) {
            min_latency_ns = workers[i].min_latency_ns;
        }
        if (workers[i].max_latency_ns > max_latency_ns) {
            max_latency_ns = workers[i].max_latency_ns;
        }
    }

    double elapsed_seconds =
        (double)elapsed_nanoseconds(&start_time, &end_time) / 1e9;
    if (total_operations > 0 && elapsed_seconds > 0.0) {
        double operations_per_second = total_operations / elapsed_seconds;
        double payload_mib_per_second =
            (double)total_operations * message_size / (1024.0 * 1024.0) /
            elapsed_seconds;
        double average_latency_ms =
            (double)total_latency_ns / total_operations / 1e6;
        printf("Host: %s:%lu\n", host, port_number);
        printf("Duration: %.3f s | clients: %lu | message: %lu bytes\n",
               elapsed_seconds, clients, message_size);
        printf("Completed echoes: %" PRIu64 "\n", total_operations);
        printf("Throughput: %.2f echoes/s | %.2f MiB/s payload\n",
               operations_per_second, payload_mib_per_second);
        printf("Round-trip latency: avg %.3f ms | min %.3f ms | max %.3f ms\n",
               average_latency_ms, min_latency_ns / 1e6,
               max_latency_ns / 1e6);
    } else {
        fprintf(stderr, "No complete echo operations were measured.\n");
        worker_failed = true;
    }

    pthread_cond_destroy(&benchmark.condition);
    pthread_mutex_destroy(&benchmark.mutex);
    free(payload);
    free(workers);
    free(threads);
    freeaddrinfo(addresses);
    return worker_failed ? EXIT_FAILURE : EXIT_SUCCESS;
}