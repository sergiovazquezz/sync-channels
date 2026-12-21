#include "channel.h"

#include "ringbuf.h"
#include "spsc_ringbuf.h"
#include "types.h"

#include <limits.h>
#include <semaphore.h>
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

typedef struct {
    SpscRingBuf ringbuf;
    sem_t slots;
    sem_t items;
} SpscChannel;

struct Channel {
    ChannelBackend backend;
    union {
        SpscChannel spsc;
        MutexChannel mutex;
    };
};

static inline bool is_valid_backend(ChannelBackend backend)
{
    return backend == CHANNEL_BACKEND_MUTEX || backend == CHANNEL_BACKEND_SPSC;
}

int channel_create(Channel** out, ChannelBackend backend, size_t element_size,
                   size_t capacity)
{
    if (!is_valid_backend(backend)) {
        return -1;
    }

    Channel* channel = malloc(sizeof(Channel));
    if (!channel) {
        return -1;
    }

    if (backend == CHANNEL_BACKEND_MUTEX) {
        RingBuf rb = ringbuf_create(element_size, capacity);
        if (rb.buf == NULL) {
            goto free_channel;
        }

        channel->backend = backend;
        channel->mutex.ringbuf = rb;

        if (pthread_mutex_init(&channel->mutex.mutex, NULL) != 0) {
            goto destroy_ringbuf;
        }

        if (pthread_cond_init(&channel->mutex.cond, NULL)) {
            goto destroy_mutex;
        }

        *out = channel;
        return 0;

    destroy_mutex:
        pthread_mutex_destroy(&channel->mutex.mutex);
    destroy_ringbuf:
        ringbuf_destroy(&rb);
    } else if (backend == CHANNEL_BACKEND_SPSC) {
        if (capacity > SEM_VALUE_MAX) {
            goto free_channel;
        }

        channel->backend = CHANNEL_BACKEND_SPSC;

        channel->spsc.ringbuf = spsc_ringbuf_create(element_size, capacity);
        if (channel->spsc.ringbuf.data == NULL) {
            goto free_channel;
        }

        if (sem_init(&channel->spsc.items, 0, 0)) {
            goto destroy_spsc_ringbuf;
        }

        if (sem_init(&channel->spsc.slots, 0, capacity)) {
            goto destroy_items;
        }

        *out = channel;
        return 0;

    destroy_items:
        sem_destroy(&channel->spsc.items);
    destroy_spsc_ringbuf:
        spsc_ringbuf_destroy(&channel->spsc.ringbuf);
    }

free_channel:
    free(channel);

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
    } else if (channel->backend == CHANNEL_BACKEND_SPSC) {
        SpscChannel* spsc = &channel->spsc;

        if (sem_trywait(&spsc->slots) != 0) {
            return CHANNEL_RESULT_FULL;
        }

        RingBufResult rb_err = spsc_ringbuf_push(&spsc->ringbuf, element);
        ChannelResult result = map_rb_err(rb_err);

        if (result == CHANNEL_RESULT_OK) {
            sem_post(&spsc->items);
        }

        return result;
    }

    return CHANNEL_RESULT_ERROR;
}

ChannelResult channel_try_recv(Channel* channel, void* out)
{
    if (!channel || !out) {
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
    } else if (channel->backend == CHANNEL_BACKEND_SPSC) {
        SpscChannel* spsc = &channel->spsc;

        if (sem_trywait(&spsc->items) != 0) {
            return CHANNEL_RESULT_EMPTY;
        }

        RingBufResult rb_err = spsc_ringbuf_pop(&spsc->ringbuf, out);
        ChannelResult result = map_rb_err(rb_err);

        if (result == CHANNEL_RESULT_OK) {
            sem_post(&spsc->slots);
        }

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
    } else if (channel->backend == CHANNEL_BACKEND_SPSC) {
        SpscChannel* spsc = &channel->spsc;

        if (sem_wait(&spsc->slots) != 0) {
            return CHANNEL_RESULT_ERROR;
        }

        RingBufResult rb_err = spsc_ringbuf_push(&spsc->ringbuf, element);

        if (rb_err == RINGBUF_RESULT_OK) {
            sem_post(&spsc->items);
            return CHANNEL_RESULT_OK;
        }
    }

    return CHANNEL_RESULT_ERROR;
}

ChannelResult channel_recv(Channel* channel, void* out)
{
    if (!channel || !out) {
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
    } else if (channel->backend == CHANNEL_BACKEND_SPSC) {
        SpscChannel* spsc = &channel->spsc;

        if (sem_wait(&spsc->items) != 0) {
            return CHANNEL_RESULT_ERROR;
        }

        RingBufResult rb_err = spsc_ringbuf_pop(&spsc->ringbuf, out);

        if (rb_err == RINGBUF_RESULT_OK) {
            sem_post(&spsc->slots);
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
    } else if (channel->backend == CHANNEL_BACKEND_SPSC) {
        sem_destroy(&channel->spsc.slots);
        sem_destroy(&channel->spsc.items);
        spsc_ringbuf_destroy(&channel->spsc.ringbuf);
    }

    free(channel);
}
