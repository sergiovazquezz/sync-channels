#ifndef SPSC_RINGBUF
#define SPSC_RINGBUF

#include "types.h"

#include <stdatomic.h>

typedef struct {
    size_t element_size;

    u8* data;
    size_t capacity;

    _Atomic size_t read_idx;
    _Atomic size_t write_idx;
} SpscRingBuf;

SpscRingBuf spsc_ringbuf_create(size_t element_size, size_t capacity);
RingBufResult spsc_ringbuf_push(SpscRingBuf* rb, const void* element);
RingBufResult spsc_ringbuf_pop(SpscRingBuf* rb, void* out);
void spsc_ringbuf_destroy(SpscRingBuf* rb);

#endif
