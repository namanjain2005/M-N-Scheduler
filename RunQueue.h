#ifndef RUN_QUEUE_H
#define RUN_QUEUE_H

#include "GreenThread.h"
#include <stdbool.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>

#define MAX_QUEUE_SIZE 512
#define RUN_QUEUE_CACHE_LINE_SIZE 64

struct CacheAlignedAtomic {
    _Alignas(RUN_QUEUE_CACHE_LINE_SIZE) _Atomic size_t value;
    char padding[RUN_QUEUE_CACHE_LINE_SIZE - sizeof(_Atomic size_t)];
};

struct RunQueue{
    // Keep the steal index and the owner's index on different cache lines.
    struct CacheAlignedAtomic top;
    struct CacheAlignedAtomic bottom;
    size_t capacity;
    _Atomic uintptr_t *buffer;
};

int initRunQueue(struct RunQueue* rq, size_t capacity);
void destroyRunQueue(struct RunQueue* rq);
// Treat this snapshot as a hint while the owner or thieves are active.
int isRunQueueEmpty(struct RunQueue* rq);
// Only the owner pushes and pops. A full push returns -1.
int enqueueRunQueue(struct RunQueue* rq, struct GreenThread* gt);
struct GreenThread* dequeueRunQueue(struct RunQueue* rq);
// Any thread may steal. NULL also means a competing operation won the race.
struct GreenThread* stealRunQueue(struct RunQueue* rq);
// Hold exclusive access to both queues. Return the oldest stolen task and
// append the rest of the oldest half (rounded up), limited by local capacity.
struct GreenThread* stealHalfRunQueueLocked(struct RunQueue* victim, struct RunQueue* local);

#endif
