#include "channel.h"

#include "ringbuf.h"
#include "spsc_ringbuf.h"
#include "types.h"

#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>

static inline void cpu_relax()
{
#if defined(__x86_64__)
    __asm__ volatile("pause");
#elif defined(__aarch64__)
    __asm__ volatile("yield");
#endif
}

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
    pthread_mutex_t mutex;
    pthread_cond_t cond;
    atomic_bool sender_waiting;
    atomic_bool receiver_waiting;
} SpscChannel;

typedef struct {
    pthread_mutex_t* mutex;
    atomic_bool* waiting;
} SpscWait;

static void spsc_finish_wait(void* arg)
{
    SpscWait* wait = arg;
    atomic_store_explicit(wait->waiting, false, memory_order_relaxed);

    if (pthread_mutex_unlock(wait->mutex)) {
        abort();
    }
}

static inline void spsc_notify(SpscChannel* spsc, const atomic_bool* waiting)
{
    atomic_thread_fence(memory_order_seq_cst);
    if (atomic_load_explicit(waiting, memory_order_relaxed) == false) {
        return;
    }

    if (pthread_mutex_lock(&spsc->mutex) || pthread_cond_signal(&spsc->cond) ||
        pthread_mutex_unlock(&spsc->mutex)) {
        abort();
    }
}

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

        if (pthread_mutex_init(&channel->mutex.mutex, NULL)) {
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

        if (pthread_mutex_init(&channel->spsc.mutex, NULL)) {
            goto destroy_spsc_ringbuf;
        }

        if (pthread_cond_init(&channel->spsc.cond, NULL)) {
            goto destroy_spsc_mutex;
        }

        atomic_init(&channel->spsc.sender_waiting, false);
        atomic_init(&channel->spsc.receiver_waiting, false);

        *out = channel;
        return 0;

    destroy_spsc_mutex:
        pthread_mutex_destroy(&channel->spsc.mutex);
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

        RingBufResult rb_err = spsc_ringbuf_push(&spsc->ringbuf, element);

        return map_rb_err(rb_err);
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

        RingBufResult rb_err = spsc_ringbuf_pop(&spsc->ringbuf, out);

        return map_rb_err(rb_err);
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

        const RingBufResult fast_rb_err =
            spsc_ringbuf_push(&spsc->ringbuf, element);

        if (fast_rb_err == RINGBUF_RESULT_FULL) {
            const size_t spin_count = spsc->ringbuf.capacity < 96 ? 128 : 0;

            for (size_t i = 0; i < spin_count; ++i) {
                if (spsc_ringbuf_push(&spsc->ringbuf, element) ==
                    RINGBUF_RESULT_OK) {
                    spsc_notify(spsc, &spsc->receiver_waiting);
                    return CHANNEL_RESULT_OK;
                }

                cpu_relax();
            }

            if (pthread_mutex_lock(&spsc->mutex)) {
                return CHANNEL_RESULT_ERROR;
            }

            RingBufResult slow_rb_err;
            SpscWait wait = { .mutex = &spsc->mutex,
                              .waiting = &spsc->sender_waiting };

            pthread_cleanup_push(spsc_finish_wait, &wait);

            atomic_store_explicit(wait.waiting, true, memory_order_relaxed);
            atomic_thread_fence(memory_order_seq_cst);

            slow_rb_err = spsc_ringbuf_push(&spsc->ringbuf, element);

            while (slow_rb_err == RINGBUF_RESULT_FULL) {
                if (pthread_cond_wait(&spsc->cond, &spsc->mutex)) {
                    slow_rb_err = RINGBUF_RESULT_ERROR;
                    break;
                }

                slow_rb_err = spsc_ringbuf_push(&spsc->ringbuf, element);
            }

            pthread_cleanup_pop(1);

            if (slow_rb_err == RINGBUF_RESULT_OK) {
                spsc_notify(spsc, &spsc->receiver_waiting);
                return CHANNEL_RESULT_OK;
            }
        } else if (fast_rb_err == RINGBUF_RESULT_OK) {
            spsc_notify(spsc, &spsc->receiver_waiting);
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

        const RingBufResult fast_rb_err = spsc_ringbuf_pop(&spsc->ringbuf, out);

        if (fast_rb_err == RINGBUF_RESULT_EMPTY) {
            const size_t spin_count = spsc->ringbuf.capacity < 96 ? 128 : 0;

            for (size_t i = 0; i < spin_count; ++i) {
                if (spsc_ringbuf_pop(&spsc->ringbuf, out) ==
                    RINGBUF_RESULT_OK) {
                    spsc_notify(spsc, &spsc->sender_waiting);
                    return CHANNEL_RESULT_OK;
                }

                cpu_relax();
            }

            if (pthread_mutex_lock(&spsc->mutex)) {
                return CHANNEL_RESULT_ERROR;
            }

            RingBufResult slow_rb_err;
            SpscWait wait = { .mutex = &spsc->mutex,
                              .waiting = &spsc->receiver_waiting };
            pthread_cleanup_push(spsc_finish_wait, &wait);

            atomic_store_explicit(wait.waiting, true, memory_order_relaxed);
            atomic_thread_fence(memory_order_seq_cst);
            slow_rb_err = spsc_ringbuf_pop(&spsc->ringbuf, out);

            while (slow_rb_err == RINGBUF_RESULT_EMPTY) {
                if (pthread_cond_wait(&spsc->cond, &spsc->mutex) != 0) {
                    slow_rb_err = RINGBUF_RESULT_ERROR;
                    break;
                }
                slow_rb_err = spsc_ringbuf_pop(&spsc->ringbuf, out);
            }

            pthread_cleanup_pop(1);

            if (slow_rb_err == RINGBUF_RESULT_OK) {
                spsc_notify(spsc, &spsc->sender_waiting);
                return CHANNEL_RESULT_OK;
            }
        } else if (fast_rb_err == RINGBUF_RESULT_OK) {
            spsc_notify(spsc, &spsc->sender_waiting);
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
        pthread_mutex_destroy(&channel->spsc.mutex);
        pthread_cond_destroy(&channel->spsc.cond);
        spsc_ringbuf_destroy(&channel->spsc.ringbuf);
    }

    free(channel);
}
