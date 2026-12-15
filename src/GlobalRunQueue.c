#include "mnscheduler/GlobalRunQueue.h"
#include "mnscheduler/RunQueue.h"

#include <assert.h>
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>

int initGlobalRunQueue(struct GlobalRunQueue* queue, size_t capacity){
    if (queue == NULL || capacity == 0 || (capacity & (capacity - 1)) != 0 ||
        capacity > SIZE_MAX / sizeof(*queue->buffer)) {
        errno = EINVAL;
        return -1;
    }
    struct GlobalRunQueueEntry* buffer = malloc(capacity * sizeof(*buffer));
    if (buffer == NULL) {
        return -1;
    }
    int error = pthread_mutex_init(&queue->lock, NULL);
    if (error != 0) {
        free(buffer);
        errno = error;
        return -1;
    }
    queue->buffer = buffer;
    queue->capacity = capacity;
    queue->head = 0;
    queue->count = 0;
    atomic_init(&queue->reserved, 0);
    return 0;
}

void destroyGlobalRunQueue(struct GlobalRunQueue* queue){
    if (queue != NULL) {
        pthread_mutex_destroy(&queue->lock);
        free(queue->buffer);
    }
}

int isGlobalRunQueueEmpty(struct GlobalRunQueue* queue){
    if (queue == NULL) {
        return 1;
    }
    pthread_mutex_lock(&queue->lock);
    int empty = queue->count == 0;
    pthread_mutex_unlock(&queue->lock);
    return empty;
}

int reserveGlobalRunQueueSlot(struct GlobalRunQueue* queue){
    size_t reserved = atomic_load_explicit(&queue->reserved, memory_order_relaxed);
    while (reserved < queue->capacity) {
        if (atomic_compare_exchange_weak_explicit(&queue->reserved, &reserved, reserved + 1,
                                                  memory_order_relaxed, memory_order_relaxed)) {
            return 0;
        }
    }
    errno = EAGAIN;
    return -1;
}

void releaseGlobalRunQueueSlot(struct GlobalRunQueue* queue){
    size_t previous = atomic_fetch_sub_explicit(&queue->reserved, 1, memory_order_relaxed);
    assert(previous > 0);
    (void)previous;
}

static void enqueueLocked(struct GlobalRunQueue* queue, struct GreenThread* gt, bool releaseOnClaim){
    assert(queue->count < queue->capacity);
    size_t tail = (queue->head + queue->count) & (queue->capacity - 1);
    queue->buffer[tail] = (struct GlobalRunQueueEntry){gt, releaseOnClaim};
    queue->count++;
}

void enqueueReservedGlobalRunQueue(struct GlobalRunQueue* queue, struct GreenThread* gt,
                                  bool releaseOnClaim){
    pthread_mutex_lock(&queue->lock);
    enqueueLocked(queue, gt, releaseOnClaim);
    pthread_mutex_unlock(&queue->lock);
}

int enqueueGlobalRunQueue(struct GlobalRunQueue* queue, struct GreenThread* gt){
    if (queue == NULL || gt == NULL) {
        errno = EINVAL;
        return -1;
    }
    if (reserveGlobalRunQueueSlot(queue) != 0) {
        return -1;
    }
    enqueueReservedGlobalRunQueue(queue, gt, true);
    return 0;
}

static struct GreenThread* dequeueLocked(struct GlobalRunQueue* queue){
    if (queue->count == 0) {
        return NULL;
    }

    struct GlobalRunQueueEntry entry = queue->buffer[queue->head];
    queue->head = (queue->head + 1) & (queue->capacity - 1);
    queue->count--;
    if (entry.releaseOnClaim) {
        releaseGlobalRunQueueSlot(queue);
    }
    return entry.thread;
}

struct GreenThread* dequeueGlobalRunQueue(struct GlobalRunQueue* queue){
    if (queue == NULL) {
        return NULL;
    }
    pthread_mutex_lock(&queue->lock);
    struct GreenThread* gt = dequeueLocked(queue);
    pthread_mutex_unlock(&queue->lock);
    return gt;
}

struct GreenThread* stealGlobalRunQueue(struct GlobalRunQueue* queue){
    return dequeueGlobalRunQueue(queue);
}

struct GreenThread* stealHalfGlobalRunQueue(struct GlobalRunQueue* queue, struct RunQueue* local){
    if (queue == NULL || local == NULL) {
        return NULL;
    }

    pthread_mutex_lock(&queue->lock);
    struct GreenThread* first = dequeueLocked(queue);
    if (first != NULL) {
        size_t extra = queue->count / 2;
        size_t freeSlots = local->capacity - runQueueSize(local);
        if (extra > freeSlots) {
            extra = freeSlots;
        }

        // The caller owns local, and concurrent thieves can only free slots.
        for (size_t i = 0; i < extra; i++) {
            int result = enqueueRunQueue(local, dequeueLocked(queue));
            assert(result == 0);
            (void)result;
        }
    }
    pthread_mutex_unlock(&queue->lock);
    return first;
}
