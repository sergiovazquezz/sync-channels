#include "types.h"

#include <pthread.h>

typedef enum {
    CHANNEL_RESULT_OK,
    CHANNEL_RESULT_ERROR,
    CHANNEL_RESULT_EMPTY,
    CHANNEL_RESULT_FULL,
    CHANNEL_RESULT_CLOSED
} ChannelResult;

typedef enum {
    CHANNEL_BACKEND_MUTEX,
    CHANNEL_BACKEND_ATOMIC
} ChannelBackend;

typedef struct Channel Channel;

i8 channel_create(Channel** out, ChannelBackend backend, size_t element_size,
                  size_t capacity);

ChannelResult channel_try_send(Channel* channel, void* element);
ChannelResult channel_try_recv(Channel* channel, void* out);

void channel_destroy(Channel* channel);
