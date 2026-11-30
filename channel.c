#include "channel.h"

#include "ringbuf.h"

#include <pthread.h>
#include <stdlib.h>

typedef struct {
    RingBuf ringbuf;
    pthread_mutex_t mutex;
} MutexChannel;

typedef struct {
} AtomicChannel;

struct Channel {
    ChannelBackend backend;
    union {
        MutexChannel mutex;
        AtomicChannel atomic;
    };
};

static inline bool is_valid_backend(ChannelBackend backend)
{
    return backend == CHANNEL_BACKEND_MUTEX;
}

i8 channel_create(Channel** out, ChannelBackend backend, size_t element_size,
                  size_t capacity)
{
    if (!is_valid_backend(backend)) {
        return -1;
    }

    RingBuf rb = ringbuf_create(element_size, capacity);
    if (rb.buf == NULL) {
        return -1;
    }

    Channel* channel = malloc(sizeof(Channel));
    if (!channel) {
        ringbuf_destroy(&rb);
        return -1;
    }

    if (backend == CHANNEL_BACKEND_MUTEX) {
        channel->backend = backend;
        channel->mutex.ringbuf = rb;

        if (pthread_mutex_init(&channel->mutex.mutex, NULL) != 0) {
            free(channel);
            ringbuf_destroy(&rb);
            return -1;
        }

        *out = channel;
        return 0;
    }

    return -1;
}

ChannelResult channel_try_send(Channel* channel, void* element)
{
    ChannelResult res = CHANNEL_RESULT_ERROR;

    if (!channel) {
        return res;
    }

    if (channel->backend == CHANNEL_BACKEND_MUTEX) {
        if (pthread_mutex_lock(&channel->mutex.mutex) != 0) {
            return CHANNEL_RESULT_ERROR;
        }

        RingBufResult rb_err = ringbuf_push(&channel->mutex.ringbuf, element);

        switch (rb_err) {
        case RINGBUF_RESULT_FULL:
            res = CHANNEL_RESULT_FULL;
            break;
        case RINGBUF_RESULT_ERROR:
            res = CHANNEL_RESULT_ERROR;
            break;
        default:
            res = CHANNEL_RESULT_OK;
        }

        pthread_mutex_unlock(&channel->mutex.mutex);
    }

    return res;
}

ChannelResult channel_try_recv(Channel* channel, void* out)
{
    ChannelResult res = CHANNEL_RESULT_ERROR;

    if (!channel) {
        return res;
    }

    if (channel->backend == CHANNEL_BACKEND_MUTEX) {
        if (pthread_mutex_lock(&channel->mutex.mutex) != 0) {
            return res;
        }

        RingBufResult rb_err = ringbuf_pop(&channel->mutex.ringbuf, out);

        switch (rb_err) {
        case RINGBUF_RESULT_ERROR:
            res = CHANNEL_RESULT_ERROR;
            break;
        case RINGBUF_RESULT_EMPTY:
            res = CHANNEL_RESULT_EMPTY;
            break;
        default:
            res = CHANNEL_RESULT_OK;
        }

        pthread_mutex_unlock(&channel->mutex.mutex);
    }

    return res;
}

void channel_destroy(Channel* channel)
{
    if (!channel || !is_valid_backend(channel->backend)) {
        return;
    }

    if (channel->backend == CHANNEL_BACKEND_MUTEX) {
        pthread_mutex_destroy(&channel->mutex.mutex);

        if (channel->mutex.ringbuf.buf != NULL) {
            ringbuf_destroy(&channel->mutex.ringbuf);
        }
    }

    free(channel);
}
