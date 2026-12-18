#include "channel.h"

#include "ringbuf.h"

#include <stdlib.h>

static inline ChannelResult map_rb_err(RingBufResult e)
{
    switch (e) {
    case RINGBUF_RESULT_OK:
        return CHANNEL_RESULT_OK;
    case RINGBUF_RESULT_ERROR:
        return CHANNEL_RESULT_ERROR;
    case RINGBUF_RESULT_EMPTY:
        return CHANNEL_RESULT_EMPTY;
    case RINGBUF_RESULT_FULL:
        return CHANNEL_RESULT_FULL;
    default:
        return CHANNEL_RESULT_ERROR;
    }
}

static void cleanup_handler(void* arg)
{
    pthread_mutex_t* mutex = arg;
    pthread_mutex_unlock(mutex);
}

typedef struct {
    RingBuf ringbuf;
    pthread_mutex_t mutex;
    pthread_cond_t cond;
} MutexChannel;

struct Channel {
    ChannelBackend backend;
    MutexChannel mutex;
};

static inline bool is_valid_backend(ChannelBackend backend)
{
    return backend == CHANNEL_BACKEND_MUTEX;
}

int channel_create(Channel** out, ChannelBackend backend, size_t element_size,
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
        goto destroy_ringbuf;
    }

    if (backend == CHANNEL_BACKEND_MUTEX) {
        channel->backend = backend;
        channel->mutex.ringbuf = rb;

        if (pthread_mutex_init(&channel->mutex.mutex, NULL) != 0) {
            goto free_channel;
        }

        if (pthread_cond_init(&channel->mutex.cond, NULL)) {
            goto destroy_mutex;
        }

        *out = channel;
        return 0;

    destroy_mutex:
        pthread_mutex_destroy(&channel->mutex.mutex);
    free_channel:
        free(channel);
    destroy_ringbuf:
        ringbuf_destroy(&rb);
    }

    return -1;
}

ChannelResult channel_try_send(Channel* channel, const void* element)
{
    if (!channel || !element) {
        return CHANNEL_RESULT_ERROR;
    }

    if (channel->backend == CHANNEL_BACKEND_MUTEX) {
        if (pthread_mutex_lock(&channel->mutex.mutex) != 0) {
            return CHANNEL_RESULT_ERROR;
        }

        RingBufResult rb_err = ringbuf_push(&channel->mutex.ringbuf, element);
        ChannelResult result = map_rb_err(rb_err);

        if (result == CHANNEL_RESULT_OK) {
            pthread_cond_broadcast(&channel->mutex.cond);
        }

        pthread_mutex_unlock(&channel->mutex.mutex);
        return result;
    }

    return CHANNEL_RESULT_ERROR;
}

ChannelResult channel_try_recv(Channel* channel, void* out)
{
    if (!channel) {
        return CHANNEL_RESULT_ERROR;
    }

    if (channel->backend == CHANNEL_BACKEND_MUTEX) {
        if (pthread_mutex_lock(&channel->mutex.mutex) != 0) {
            return CHANNEL_RESULT_ERROR;
        }

        RingBufResult rb_err = ringbuf_pop(&channel->mutex.ringbuf, out);
        ChannelResult result = map_rb_err(rb_err);

        if (result == CHANNEL_RESULT_OK) {
            pthread_cond_broadcast(&channel->mutex.cond);
        }

        pthread_mutex_unlock(&channel->mutex.mutex);
        return result;
    }

    return CHANNEL_RESULT_ERROR;
}

ChannelResult channel_send(Channel* channel, const void* element)
{
    if (!channel || !element) {
        return CHANNEL_RESULT_ERROR;
    }

    if (channel->backend == CHANNEL_BACKEND_MUTEX) {
        MutexChannel* backend = &channel->mutex;

        if (pthread_mutex_lock(&backend->mutex) != 0) {
            return CHANNEL_RESULT_ERROR;
        }

        RingBufResult rb_err;
        pthread_cleanup_push(cleanup_handler, &backend->mutex);

        while (backend->ringbuf.count == backend->ringbuf.capacity) {
            pthread_cond_wait(&backend->cond, &backend->mutex);
        }

        rb_err = ringbuf_push(&backend->ringbuf, element);

        pthread_cond_broadcast(&backend->cond);
        pthread_cleanup_pop(1);

        if (rb_err == RINGBUF_RESULT_OK) {
            return CHANNEL_RESULT_OK;
        }
    }

    return CHANNEL_RESULT_ERROR;
}

ChannelResult channel_recv(Channel* channel, void* out)
{
    if (!channel) {
        return CHANNEL_RESULT_ERROR;
    }

    if (channel->backend == CHANNEL_BACKEND_MUTEX) {
        MutexChannel* backend = &channel->mutex;

        if (pthread_mutex_lock(&backend->mutex) != 0) {
            return CHANNEL_RESULT_ERROR;
        }

        RingBufResult rb_err;
        pthread_cleanup_push(cleanup_handler, &backend->mutex);

        while (backend->ringbuf.count == 0) {
            pthread_cond_wait(&backend->cond, &backend->mutex);
        }

        rb_err = ringbuf_pop(&backend->ringbuf, out);

        pthread_cond_broadcast(&backend->cond);
        pthread_cleanup_pop(1);

        if (rb_err == RINGBUF_RESULT_OK) {
            return CHANNEL_RESULT_OK;
        }
    }

    return CHANNEL_RESULT_ERROR;
}

void channel_destroy(Channel* channel)
{
    if (!channel || !is_valid_backend(channel->backend)) {
        return;
    }

    if (channel->backend == CHANNEL_BACKEND_MUTEX) {
        pthread_mutex_destroy(&channel->mutex.mutex);
        pthread_cond_destroy(&channel->mutex.cond);
        ringbuf_destroy(&channel->mutex.ringbuf);
    }

    free(channel);
}
