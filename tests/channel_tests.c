#include "channel.h"

#include <assert.h>
#include <unistd.h>

typedef struct {
    Channel* channel;
    size_t num_values;
    size_t max_values;
} RecvTask;

static void* recv_in_order(void* arg)
{
    RecvTask* task = arg;
    size_t value;

    for (size_t i = 0; i < task->max_values; ++i) {
        ChannelResult result = channel_recv(task->channel, &value);
        assert(result == CHANNEL_RESULT_OK);
        assert(i == value);
        task->num_values += 1;
    }

    return NULL;
}

static void channel_transfers_in_order(ChannelBackend backend)
{
    Channel* channel;
    int rc = channel_create(&channel, backend, sizeof(size_t), 1);
    assert(rc == 0 && "Failed to create channel\n");

    const size_t max_values = 1000;

    pthread_t receiver;
    RecvTask task = { .channel = channel, .max_values = max_values };
    rc = pthread_create(&receiver, NULL, recv_in_order, &task);
    assert(rc == 0 && "Failed to spawn receiver thread\n");

    for (size_t i = 0; i < max_values; ++i) {
        ChannelResult result = channel_send(channel, &i);
        assert(result == CHANNEL_RESULT_OK);
    }

    rc = pthread_join(receiver, NULL);
    assert(rc == 0 && "Failed to join thread\n");
    assert(task.num_values == max_values &&
           "Received incorrect number of values\n");

    channel_destroy(channel);
}

static void channel_try_operations(ChannelBackend backend)
{
    Channel* channel;
    int rc = channel_create(&channel, backend, sizeof(int), 2);
    assert(rc == 0 && "Failed to create channel\n");

    int recv = 0;
    ChannelResult result = channel_try_recv(channel, &recv);
    assert(result == CHANNEL_RESULT_EMPTY && recv == 0);

    int to_send = 58;
    result = channel_try_send(channel, &to_send);
    assert(result == CHANNEL_RESULT_OK);

    to_send = 99;
    result = channel_try_send(channel, &to_send);
    assert(result == CHANNEL_RESULT_OK);

    result = channel_try_send(channel, &to_send);
    assert(result == CHANNEL_RESULT_FULL);

    result = channel_try_recv(channel, &recv);
    assert(result == CHANNEL_RESULT_OK && recv == 58);

    result = channel_try_recv(channel, &recv);
    assert(result == CHANNEL_RESULT_OK && recv == 99);

    result = channel_try_recv(channel, &recv);
    assert(result == CHANNEL_RESULT_EMPTY && recv == 99);

    channel_destroy(channel);
}

static void* recv_cancel(void* arg)
{
    int value;
    channel_recv(arg, &value);
    return NULL;
}

static void channel_usable_after_receiver_cancel(ChannelBackend backend)
{
    Channel* channel;
    int rc = channel_create(&channel, backend, sizeof(int), 1);
    assert(rc == 0 && "Failed to create channel\n");

    pthread_t receiver;
    rc = pthread_create(&receiver, NULL, recv_cancel, channel);
    assert(rc == 0);

    rc = pthread_cancel(receiver);
    assert(rc == 0);

    void* status = NULL;
    rc = pthread_join(receiver, &status);
    assert(rc == 0 && status == PTHREAD_CANCELED);

    int send_value = 99;
    ChannelResult result = channel_send(channel, &send_value);
    assert(result == CHANNEL_RESULT_OK);

    int recv_value = 0;
    result = channel_try_recv(channel, &recv_value);
    assert(recv_value == send_value && result == CHANNEL_RESULT_OK);

    result = channel_try_recv(channel, &recv_value);
    assert(recv_value == send_value && result == CHANNEL_RESULT_EMPTY);

    channel_destroy(channel);
}

static void* worker_data_cancel(void* arg)
{
    Channel* channel = arg;

    int value = 99;
    channel_send(channel, &value);

    return NULL;
}

static void channel_preserves_data_after_sender_cancel(ChannelBackend backend)
{
    Channel* channel;

    int rc = channel_create(&channel, backend, sizeof(int), 1);
    assert(rc == 0);

    int send_value = 8;
    ChannelResult result = channel_send(channel, &send_value);
    assert(result == CHANNEL_RESULT_OK);

    pthread_t worker;
    rc = pthread_create(&worker, NULL, worker_data_cancel, channel);
    assert(rc == 0);

    rc = pthread_cancel(worker);
    assert(rc == 0);

    void* status = NULL;
    rc = pthread_join(worker, &status);
    assert(rc == 0 && status == PTHREAD_CANCELED);

    int recv_value = 0;
    result = channel_recv(channel, &recv_value);
    assert(recv_value == send_value && result == CHANNEL_RESULT_OK);

    result = channel_try_recv(channel, &recv_value);
    assert(result == CHANNEL_RESULT_EMPTY);

    channel_destroy(channel);
}

int main()
{
#define NUM_CHANNEL_BACKENDS 2
    const ChannelBackend backends[] = { CHANNEL_BACKEND_MUTEX,
                                        CHANNEL_BACKEND_SPSC };

    const size_t num_backends = sizeof(backends) / sizeof(backends[0]);

    for (size_t i = 0; i < num_backends; ++i) {
        ChannelBackend backend = backends[i];

        channel_transfers_in_order(backend);
        channel_try_operations(backend);
        channel_usable_after_receiver_cancel(backend);
        channel_preserves_data_after_sender_cancel(backend);
    }

    return 0;
}
