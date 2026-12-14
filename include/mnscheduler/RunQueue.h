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
// Treat these snapshots as hints while the owner or thieves are active.
size_t runQueueSize(const struct RunQueue* rq);
int isRunQueueEmpty(struct RunQueue* rq);
// Only the owner pushes and pops. A full push returns -1.
int enqueueRunQueue(struct RunQueue* rq, struct GreenThread* gt);
struct GreenThread* dequeueRunQueue(struct RunQueue* rq);
// Any thread may steal. NULL also means a competing operation won the race.
struct GreenThread* stealRunQueue(struct RunQueue* rq);
// Only the owner of local may call this. Claim up to half of the sampled
// victim count (rounded up), one task at a time. Return the first task and
// append any others to local, stopping on interference or lack of space.
struct GreenThread* stealHalfRunQueue(struct RunQueue* victim, struct RunQueue* local);

#endif
