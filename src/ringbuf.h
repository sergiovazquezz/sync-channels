#ifndef RINGBUF_H
#define RINGBUF_H

#include "types.h"

typedef enum {
    RINGBUF_RESULT_OK,
    RINGBUF_RESULT_ERROR,
    RINGBUF_RESULT_EMPTY,
    RINGBUF_RESULT_FULL,
} RingBufResult;

typedef struct {
    size_t element_size;

    u8* buf;
    size_t count;
    size_t capacity;

    size_t read_idx;
    size_t write_idx;
} RingBuf;

RingBuf ringbuf_create(size_t element_size, size_t capacity);
bool ringbuf_is_full(const RingBuf* rb);
bool ringbuf_is_empty(const RingBuf* rb);
RingBufResult ringbuf_push(RingBuf* rb, const void* element);
RingBufResult ringbuf_pop(RingBuf* rb, void* out);
void ringbuf_destroy(RingBuf* rb);

#endif
