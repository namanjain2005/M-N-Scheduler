#ifndef RUN_QUEUE_H
#define RUN_QUEUE_H

#include "GreenThread.h"
#include <stdbool.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>

#define MAX_QUEUE_SIZE 512
#define RUN_QUEUE_ENQUEUE_RETRIES 8
#define RUN_QUEUE_CACHE_LINE_SIZE 64

struct CacheAlignedAtomic {
    _Alignas(RUN_QUEUE_CACHE_LINE_SIZE) _Atomic size_t value;
    char padding[RUN_QUEUE_CACHE_LINE_SIZE - sizeof(_Atomic size_t)];
};

//had to check properly seems very overheady
struct RunQueue{
    // Keep thief-owned top and owner-owned bottom on different cache lines.
    struct CacheAlignedAtomic top;//to steal from
    struct CacheAlignedAtomic bottom;//next aval slot and owner work
    size_t capacity; // capacity power of two
    struct GreenThread **buffer;
};

int initRunQueue(struct RunQueue* rq, size_t capacity);
void destroyRunQueue(struct RunQueue* rq);
int isRunQueueEmpty(struct RunQueue* rq);
int enqueueRunQueue(struct RunQueue* rq, struct GreenThread* gt);
int enqueueRunQueueWithRetry(struct RunQueue* rq, struct GreenThread* gt, int maxAttempts);
struct GreenThread* dequeueRunQueue(struct RunQueue* rq);
struct GreenThread* stealRunQueue(struct RunQueue* rq);

#endif
