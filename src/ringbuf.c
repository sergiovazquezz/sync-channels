#include "ringbuf.h"

#include <stdlib.h>
#include <string.h>

RingBuf ringbuf_create(size_t element_size, size_t capacity)
{
    RingBuf rb = { 0 };

    if (capacity == 0 || element_size == 0 ||
        capacity > SIZE_MAX / element_size) {
        return rb;
    }

    rb.buf = malloc(element_size * capacity);
    if (!rb.buf) {
        return rb;
    }

    rb.element_size = element_size;
    rb.capacity = capacity;

    return rb;
}

bool ringbuf_is_full(const RingBuf* rb) { return rb->count == rb->capacity; }

bool ringbuf_is_empty(const RingBuf* rb) { return rb->count == 0; }

RingBufResult ringbuf_push(RingBuf* rb, const void* element)
{
    if (!element || !rb || !rb->buf) {
        return RINGBUF_RESULT_ERROR;
    }

    if (ringbuf_is_full(rb)) {
        return RINGBUF_RESULT_FULL;
    }

    u8* dest = rb->buf + (rb->write_idx * rb->element_size);

    memcpy(dest, element, rb->element_size);

    ++rb->count;
    rb->write_idx = (rb->write_idx + 1) % rb->capacity;

    return RINGBUF_RESULT_OK;
}

RingBufResult ringbuf_pop(RingBuf* rb, void* out)
{
    if (!rb || !rb->buf || !out) {
        return RINGBUF_RESULT_ERROR;
    }

    if (rb->count == 0) {
        return RINGBUF_RESULT_EMPTY;
    }

    const u8* src = rb->buf + (rb->read_idx * rb->element_size);

    memcpy(out, src, rb->element_size);

    --rb->count;
    rb->read_idx = (rb->read_idx + 1) % rb->capacity;

    return RINGBUF_RESULT_OK;
}

void ringbuf_destroy(RingBuf* rb)
{
    if (!rb) {
        return;
    }

    free(rb->buf);
    *rb = (RingBuf) { 0 };
}
