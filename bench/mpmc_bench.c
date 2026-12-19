#include "benchmark.h"
#include "channel.h"
#include "types.h"

#include <inttypes.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define DEFAULT_CHANNEL_BACKEND CHANNEL_BACKEND_MUTEX

#define RECV_STOP_VALUE UINT64_MAX

#define NUM_SENDERS 4
#define NUM_RECEIVERS 4

typedef struct {
    Channel* channel;
    u64 msg_count;
} BenchmarkTask;

static void* recv_worker(void* arg)
{
    BenchmarkTask* task = arg;
    u64 received = 0;

    for (;;) {
        u64 value = 0;
        ChannelResult chan_res = channel_recv(task->channel, &value);

        if (chan_res != CHANNEL_RESULT_OK) {
            fprintf(stderr, "Failed at channel_recv with %d\n", chan_res);
            exit(EXIT_FAILURE);
        }

        if (value == RECV_STOP_VALUE) {
            break;
        }

        ++received;
    }

    task->msg_count = received;
    return NULL;
}

static void* send_worker(void* arg)
{
    BenchmarkTask* task = arg;

    for (u64 value = 0; value < task->msg_count; ++value) {
        ChannelResult chan_res = channel_send(task->channel, &value);
        if (chan_res != CHANNEL_RESULT_OK) {
            fprintf(stderr,
                    "Failed at channel_send with %d, value %" PRIu64 "\n",
                    chan_res, value);
            exit(EXIT_FAILURE);
        }
    }

    return NULL;
}

double mpmc_run_once(size_t capacity, u64 msg_count)
{
    Channel* channel = NULL;
    int rc = channel_create(&channel, DEFAULT_CHANNEL_BACKEND, sizeof(u64),
                            capacity);
    if (rc != 0) {
        fprintf(stderr, "Failed to create channel\n");
        exit(EXIT_FAILURE);
    }

    pthread_t send_threads[NUM_SENDERS];
    pthread_t recv_threads[NUM_RECEIVERS];
    BenchmarkTask send_tasks[NUM_SENDERS];
    BenchmarkTask recv_tasks[NUM_RECEIVERS];

    for (size_t i = 0; i < NUM_RECEIVERS; ++i) {
        recv_tasks[i].channel = channel;

        rc =
            pthread_create(&recv_threads[i], NULL, recv_worker, &recv_tasks[i]);
        if (rc != 0) {
            fprintf(stderr, "pthread_create receiver: %s\n", strerror(rc));
            exit(EXIT_FAILURE);
        }
    }

    const u64 messages_per_sender = msg_count / NUM_SENDERS;
    const u64 extra_messages = msg_count % NUM_SENDERS;
    const struct timespec start = time_now();

    for (size_t i = 0; i < NUM_SENDERS; ++i) {
        send_tasks[i].channel = channel;
        send_tasks[i].msg_count = messages_per_sender + (i < extra_messages);

        rc =
            pthread_create(&send_threads[i], NULL, send_worker, &send_tasks[i]);
        if (rc != 0) {
            fprintf(stderr, "pthread_create sender: %s\n", strerror(rc));
            exit(EXIT_FAILURE);
        }
    }

    for (size_t i = 0; i < NUM_SENDERS; ++i) {
        rc = pthread_join(send_threads[i], NULL);
        if (rc != 0) {
            fprintf(stderr, "pthread_join sender: %s\n", strerror(rc));
            exit(EXIT_FAILURE);
        }
    }

    const u64 stop_value = RECV_STOP_VALUE;
    for (size_t i = 0; i < NUM_RECEIVERS; ++i) {
        ChannelResult chan_res = channel_send(channel, &stop_value);
        if (chan_res != CHANNEL_RESULT_OK) {
            fprintf(stderr, "Failed to send stop value number %zu\n", i);
            exit(EXIT_FAILURE);
        }
    }

    for (size_t i = 0; i < NUM_RECEIVERS; ++i) {
        rc = pthread_join(recv_threads[i], NULL);
        if (rc != 0) {
            fprintf(stderr, "pthread_join receiver: %s\n", strerror(rc));
            exit(EXIT_FAILURE);
        }
    }

    const struct timespec end = time_now();

    channel_destroy(channel);

    u64 received = 0;
    for (size_t i = 0; i < NUM_RECEIVERS; ++i) {
        received += recv_tasks[i].msg_count;
    }

    if (received != msg_count) {
        fprintf(stderr,
                "Expected %" PRIu64 " messages but received %" PRIu64 "\n",
                msg_count, received);
        exit(EXIT_FAILURE);
    }

    double seconds = (double)(end.tv_sec - start.tv_sec) +
                     (double)(end.tv_nsec - start.tv_nsec) / 1e9;

    if (seconds <= 0) {
        fprintf(stderr, "Elapsed time is invalid\n");
        exit(EXIT_FAILURE);
    }

    return received / seconds;
}
