#include "mnscheduler/RunQueue.h"
#include <errno.h>
#include <stdlib.h>
#include <stddef.h>

// The standalone deque probes can pause these operations at known points.
#ifndef RUN_QUEUE_PROBE
#define RUN_QUEUE_PROBE(stage, queue) ((void)0)
#endif

_Static_assert(offsetof(struct RunQueue, bottom) - offsetof(struct RunQueue, top) >=
    RUN_QUEUE_CACHE_LINE_SIZE,
    "RunQueue top and bottom should not share a cache-line-sized slot");
_Static_assert(offsetof(struct RunQueue, capacity) - offsetof(struct RunQueue, bottom) >=
    RUN_QUEUE_CACHE_LINE_SIZE,
    "RunQueue bottom should not share a cache-line-sized slot with metadata");
_Static_assert(sizeof(struct CacheAlignedAtomic) == RUN_QUEUE_CACHE_LINE_SIZE,
    "CacheAlignedAtomic should fill exactly one cache-line-sized slot");
_Static_assert(sizeof(struct RunQueue) % RUN_QUEUE_CACHE_LINE_SIZE == 0,
    "RunQueue size must be a multiple of its allocation alignment");

int initRunQueue(struct RunQueue* rq, size_t capacity){
    if (rq == NULL) {
        errno = EINVAL;
        return -1;
    }
    atomic_init(&rq->top.value, 0);
    atomic_init(&rq->bottom.value, 0);
    rq->capacity = 0;
    rq->buffer = NULL;
    if (capacity == 0 || capacity > SIZE_MAX / 2 ||
        (capacity & (capacity - 1)) != 0) {
        errno = EINVAL;
        return -1;
    }

    rq->buffer = calloc(capacity, sizeof(*rq->buffer));
    if (rq->buffer == NULL) {
        return -1;
    }

    for (size_t i = 0; i < capacity; i++) {
        atomic_init(&rq->buffer[i], 0);
    }
    rq->capacity = capacity;
    return 0;
}

void destroyRunQueue(struct RunQueue* rq){
    if(rq == NULL){
        return;
    }
    free(rq->buffer);
}

int enqueueRunQueue(struct RunQueue* rq, struct GreenThread* gt){
    if (rq == NULL || gt == NULL) {
        return -1;
    }
    size_t bottom = atomic_load_explicit(&rq->bottom.value, memory_order_relaxed);
    size_t top = atomic_load_explicit(&rq->top.value, memory_order_acquire);
    if (bottom - top >= rq->capacity) {
        return -1;
    }

    atomic_store_explicit(&rq->buffer[bottom & (rq->capacity - 1)],
                          (uintptr_t)(void *)gt, memory_order_relaxed);
    RUN_QUEUE_PROBE(BEFORE_PUSH_PUBLISH, rq);
    // Publish the slot before thieves can see the new bottom.
    atomic_thread_fence(memory_order_release);
    atomic_store_explicit(&rq->bottom.value, bottom + 1, memory_order_relaxed);
    return 0;
}

struct GreenThread* dequeueRunQueue(struct RunQueue* rq){
    if (rq == NULL) {
        return NULL;
    }

    size_t bottom = atomic_load_explicit(&rq->bottom.value, memory_order_relaxed) - 1;
    atomic_store_explicit(&rq->bottom.value, bottom, memory_order_relaxed);
    atomic_thread_fence(memory_order_seq_cst);
    size_t top = atomic_load_explicit(&rq->top.value, memory_order_relaxed);

    // Capacity is below half the index range, so a large distance means
    // bottom is behind top. This also covers the empty decrement at zero.
    if (bottom - top > SIZE_MAX / 2) {
        atomic_store_explicit(&rq->bottom.value, bottom + 1, memory_order_relaxed);
        return NULL;
    }

    uintptr_t slot = atomic_load_explicit(&rq->buffer[bottom & (rq->capacity - 1)],
                                          memory_order_relaxed);
    if (top == bottom) {
        // The owner and thieves contend for the last item through top.
        RUN_QUEUE_PROBE(BEFORE_OWNER_LAST_CLAIM, rq);
        bool claimed = atomic_compare_exchange_strong_explicit(
            &rq->top.value, &top, top + 1, memory_order_seq_cst, memory_order_relaxed);
        atomic_store_explicit(&rq->bottom.value, bottom + 1, memory_order_relaxed);
        if (!claimed) {
            return NULL;
        }
    }
    return (void *)slot;
}

static size_t sampleStealCount(struct RunQueue* rq, size_t* top){
    *top = atomic_load_explicit(&rq->top.value, memory_order_acquire);
    atomic_thread_fence(memory_order_seq_cst);
    size_t bottom = atomic_load_explicit(&rq->bottom.value, memory_order_acquire);
    size_t count = bottom - *top;
    return count <= rq->capacity ? count : 0;
}

static uintptr_t claimTop(struct RunQueue* rq, size_t top){
    // A delayed thief may read a reused slot. Interpret its value as a
    // pointer only after claiming the matching index.
    RUN_QUEUE_PROBE(BEFORE_STEAL_SLOT_READ, rq);
    uintptr_t slot = atomic_load_explicit(&rq->buffer[top & (rq->capacity - 1)],
                                          memory_order_relaxed);
    if (!atomic_compare_exchange_strong_explicit(
            &rq->top.value, &top, top + 1, memory_order_seq_cst, memory_order_relaxed)) {
        return 0;
    }
    return slot;
}

struct GreenThread* stealRunQueue(struct RunQueue* rq){
    size_t top;
    if (rq == NULL || sampleStealCount(rq, &top) == 0) {
        return NULL;
    }
    return (void *)claimTop(rq, top);
}

struct GreenThread* stealHalfRunQueue(struct RunQueue* victim, struct RunQueue* local){
    if (victim == NULL || local == NULL || victim == local) {
        return NULL;
    }
    size_t top;
    size_t count = sampleStealCount(victim, &top);
    if (count == 0) {
        return NULL;
    }
    uintptr_t first = claimTop(victim, top);
    if (first == 0) {
        return NULL;
    }
    RUN_QUEUE_PROBE(AFTER_BATCH_FIRST_CLAIM, victim);

    size_t localBottom = atomic_load_explicit(&local->bottom.value, memory_order_relaxed);
    size_t localTop = atomic_load_explicit(&local->top.value, memory_order_acquire);
    size_t freeSlots = local->capacity - (localBottom - localTop);
    size_t limit = (count - 1) / 2;
    if (limit > freeSlots) {
        limit = freeSlots;
    }

    size_t copied = 0;
    size_t localMask = local->capacity - 1;
    for (; copied < limit; copied++) {
        size_t nextTop;
        // The owner can shrink bottom without advancing top. Recheck both
        // indices through the usual single-item steal protocol for each entry.
        if (sampleStealCount(victim, &nextTop) == 0 || nextTop != top + 1 + copied) {
            break;
        }
        uintptr_t slot = claimTop(victim, nextTop);
        if (slot == 0) {
            break;
        }
        atomic_store_explicit(&local->buffer[(localBottom + copied) & localMask],
                              slot, memory_order_relaxed);
    }
    if (copied != 0) {
        RUN_QUEUE_PROBE(BEFORE_BATCH_PUBLISH, local);
        atomic_thread_fence(memory_order_release);
        atomic_store_explicit(&local->bottom.value, localBottom + copied, memory_order_relaxed);
    }
    return (void *)first;
}

size_t runQueueSize(const struct RunQueue* rq){
    if (rq == NULL) {
        return 0;
    }
    size_t top = atomic_load_explicit(&rq->top.value, memory_order_acquire);
    size_t bottom = atomic_load_explicit(&rq->bottom.value, memory_order_acquire);
    size_t count = bottom - top;
    return count <= rq->capacity ? count : 0;
}

int isRunQueueEmpty(struct RunQueue* rq){
    return runQueueSize(rq) == 0;
}
