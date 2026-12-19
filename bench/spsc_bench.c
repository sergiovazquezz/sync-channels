#include "benchmark.h"
#include "channel.h"
#include "types.h"

#include <inttypes.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define DEFAULT_CHANNEL_BACKEND CHANNEL_BACKEND_MUTEX

typedef struct {
    Channel* channel;
    u64 msg_count;
    struct timespec end;
} BenchmarkTask;

static void* recv_worker(void* arg)
{
    BenchmarkTask* task = arg;

    for (u64 expected = 0; expected < task->msg_count; ++expected) {
        u64 value = 0;
        ChannelResult chan_res = channel_recv(task->channel, &value);

        if (chan_res != CHANNEL_RESULT_OK) {
            fprintf(stderr,
                    "Failed at channel_recv with %d, expected %" PRIu64 "\n",
                    chan_res, expected);
            exit(EXIT_FAILURE);
        }

        if (value != expected) {
            fprintf(stderr, "Expected %" PRIu64 ", but got %" PRIu64 "\n",
                    expected, value);
            exit(EXIT_FAILURE);
        }
    }

    task->end = time_now();

    return NULL;
}

double spsc_run_once(size_t capacity, u64 msg_count)
{
    struct timespec start = time_now();

    Channel* channel = NULL;
    int rc = channel_create(&channel, DEFAULT_CHANNEL_BACKEND, sizeof(u64),
                            capacity);
    if (rc != 0) {
        fprintf(stderr, "Failed to create channel\n");
        exit(EXIT_FAILURE);
    }

    pthread_t recv_thread;
    BenchmarkTask worker_task = { .channel = channel, .msg_count = msg_count };

    rc = pthread_create(&recv_thread, NULL, recv_worker, &worker_task);
    if (rc != 0) {
        fprintf(stderr, "pthread_create: %s\n", strerror(rc));
        channel_destroy(channel);
        exit(EXIT_FAILURE);
    }

    for (u64 value = 0; value < msg_count; ++value) {
        ChannelResult chan_res = channel_send(channel, &value);

        if (chan_res != CHANNEL_RESULT_OK) {
            fprintf(stderr, "Failed to send %" PRIu64 "\n", value);
            exit(EXIT_FAILURE);
        }
    }

    rc = pthread_join(recv_thread, NULL);
    if (rc != 0) {
        fprintf(stderr, "pthread_join: %s\n", strerror(rc));
        exit(EXIT_FAILURE);
    }

    channel_destroy(channel);

    double seconds = (double)(worker_task.end.tv_sec - start.tv_sec) +
                     (double)(worker_task.end.tv_nsec - start.tv_nsec) / 1e9;

    if (seconds <= 0) {
        fprintf(stderr, "Elapsed time is invalid\n");
        exit(EXIT_FAILURE);
    }

    return msg_count / seconds;
}
