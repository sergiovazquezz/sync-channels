#include "spsc_ringbuf.h"

#include "types.h"

#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>

static inline bool spsc_ringbuf_is_full(const SpscRingBuf* rb, size_t write_idx)
{
    const size_t read_idx =
        atomic_load_explicit(&rb->read_idx, memory_order_acquire);

    const size_t opposite_lap = write_idx < rb->capacity
                                    ? write_idx + rb->capacity
                                    : write_idx - rb->capacity;

    return opposite_lap == read_idx;
}

static inline bool spsc_ringbuf_is_empty(const SpscRingBuf* rb, size_t read_idx)
{
    return read_idx ==
           atomic_load_explicit(&rb->write_idx, memory_order_acquire);
}

SpscRingBuf spsc_ringbuf_create(size_t element_size, size_t capacity)
{
    SpscRingBuf rb = { 0 };

    if (element_size == 0 || capacity == 0 ||
        capacity > SIZE_MAX / element_size || capacity > SIZE_MAX / 2) {
        return rb;
    }

    rb.data = malloc(element_size * capacity);
    if (!rb.data) {
        return rb;
    }

    rb.capacity = capacity;
    rb.element_size = element_size;

    return rb;
}

RingBufResult spsc_ringbuf_push(SpscRingBuf* rb, const void* element)
{
    if (!rb || !rb->data || !element) {
        return RINGBUF_RESULT_ERROR;
    }

    const size_t write_idx =
        atomic_load_explicit(&rb->write_idx, memory_order_relaxed);

    if (spsc_ringbuf_is_full(rb, write_idx)) {
        return RINGBUF_RESULT_FULL;
    }

    const size_t slot =
        write_idx < rb->capacity ? write_idx : write_idx - rb->capacity;

    u8* dst = rb->data + (slot * rb->element_size);
    memcpy(dst, element, rb->element_size);

    size_t next_write = write_idx + 1;
    if (next_write > rb->capacity * 2 - 1) {
        next_write = 0;
    }

    atomic_store_explicit(&rb->write_idx, next_write, memory_order_release);

    return RINGBUF_RESULT_OK;
}

RingBufResult spsc_ringbuf_pop(SpscRingBuf* rb, void* out)
{
    if (!rb || !rb->data || !out) {
        return RINGBUF_RESULT_ERROR;
    }

    const size_t read_idx =
        atomic_load_explicit(&rb->read_idx, memory_order_relaxed);

    if (spsc_ringbuf_is_empty(rb, read_idx)) {
        return RINGBUF_RESULT_EMPTY;
    }

    const size_t slot =
        read_idx < rb->capacity ? read_idx : read_idx - rb->capacity;

    const u8* src = rb->data + (slot * rb->element_size);
    memcpy(out, src, rb->element_size);

    size_t next_read = read_idx + 1;
    if (next_read > rb->capacity * 2 - 1) {
        next_read = 0;
    }

    atomic_store_explicit(&rb->read_idx, next_read, memory_order_release);

    return RINGBUF_RESULT_OK;
}

void spsc_ringbuf_destroy(SpscRingBuf* rb)
{
    if (!rb) {
        return;
    }

    free(rb->data);
    *rb = (SpscRingBuf) { 0 };
}
