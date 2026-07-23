#include "RunQueue.h"
#include <stdlib.h>
#include <assert.h>
#include <stddef.h>
#include <sched.h>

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
        return -1;
    }
    assert(capacity != 0 && (capacity & (capacity - 1)) == 0);
    rq->buffer = calloc(capacity, sizeof(struct GreenThread *));
    if (rq->buffer == NULL) {
        return -1;
    }

    atomic_init(&rq->top.value, 0);
    atomic_init(&rq->bottom.value, 0);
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
    if (bottom - top >= rq->capacity){
        // there are many similar spurious failure in this
        // but it is fine as bottom top getting changed is rare
        return -1;
    }

    rq->buffer[bottom & (rq->capacity - 1)] = gt;
    atomic_thread_fence(memory_order_release);//publish item before we say we can steal
    atomic_store_explicit(&rq->bottom.value,bottom + 1,memory_order_relaxed);
    return 0;
}

int enqueueRunQueueWithRetry(struct RunQueue* rq, struct GreenThread* gt, int maxAttempts){
    if (maxAttempts <= 0) {
        maxAttempts = 1;
    }

    for (int attempt = 0; attempt < maxAttempts; attempt++) {
        if (enqueueRunQueue(rq, gt) == 0) {
            return 0;
        }
        sched_yield();
    }

    return -1;
}

struct GreenThread* dequeueRunQueue(struct RunQueue* rq){
    if (rq == NULL){
        return NULL;
    }

    size_t bottom = atomic_load_explicit(&rq->bottom.value,memory_order_relaxed);
    if(bottom == 0){
        size_t top = atomic_load_explicit(&rq->top.value,memory_order_relaxed);
        if (top > bottom) {
            atomic_store_explicit(&rq->bottom.value,top,memory_order_relaxed);
        }
        return NULL;
    }
    bottom--;
    atomic_store_explicit(&rq->bottom.value,bottom,memory_order_relaxed);
    atomic_thread_fence(memory_order_seq_cst);
    size_t top = atomic_load_explicit(&rq->top.value,memory_order_relaxed);

    if (top <= bottom){
        struct GreenThread *gt = rq->buffer[bottom & (rq->capacity - 1)];
        if (top == bottom){
            if (!atomic_compare_exchange_strong(&rq->top.value,&top,top + 1)){
                gt = NULL;
            }
            atomic_store(&rq->bottom.value,bottom + 1);
        }
        return gt;
    }
    atomic_store_explicit(&rq->bottom.value,top,memory_order_relaxed);
    return NULL;
}

struct GreenThread* stealRunQueue(struct RunQueue* rq){
    if (rq == NULL){
        return NULL;
    }

    size_t top = atomic_load_explicit(&rq->top.value,memory_order_acquire);

    atomic_thread_fence(memory_order_seq_cst);

    size_t bottom =atomic_load_explicit(&rq->bottom.value,memory_order_acquire);

    if (top >= bottom)
        return NULL;

    struct GreenThread *gt = rq->buffer[top & (rq->capacity - 1)];

    if (atomic_compare_exchange_strong_explicit(&rq->top.value,&top,top + 1,memory_order_seq_cst,memory_order_relaxed))
        return gt;

    return NULL;
}

int isRunQueueEmpty(struct RunQueue* rq){
    if (rq == NULL) {
        return 1;
    }
    size_t top = atomic_load_explicit(&rq->top.value, memory_order_acquire);
    size_t bottom = atomic_load_explicit(&rq->bottom.value, memory_order_acquire);
    return top >= bottom;
}
