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

bool ringbuf_push(RingBuf* rb, const void* element)
{
    if (!element || !rb || !rb->buf) {
        return false;
    }

    if (rb->count == rb->capacity) {
        return false;
    }

    void* dest = rb->buf + (rb->write_idx * rb->element_size);

    memcpy(dest, element, rb->element_size);

    ++rb->count;
    rb->write_idx = (rb->write_idx + 1) % rb->capacity;

    return true;
}

bool ringbuf_pop(RingBuf* rb, void* out)
{
    if (!rb || !rb->buf || rb->count == 0) {
        return false;
    }

    if (!out) {
        return false;
    }

    void* src = rb->buf + (rb->read_idx * rb->element_size);

    memcpy(out, src, rb->element_size);

    --rb->count;
    rb->read_idx = (rb->read_idx + 1) % rb->capacity;

    return true;
}

void ringbuf_destroy(RingBuf* rb)
{
    if (!rb) {
        return;
    }

    free(rb->buf);
    *rb = (RingBuf) { 0 };
}
