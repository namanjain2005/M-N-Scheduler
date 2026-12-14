#include "mnscheduler/GlobalRunQueue.h"

#include <assert.h>
#include <errno.h>

int initGlobalRunQueue(struct GlobalRunQueue* queue, size_t capacity){
    if (queue == NULL) {
        errno = EINVAL;
        return -1;
    }
    if (initRunQueue(&queue->ring, capacity) != 0) {
        return -1;
    }

    int error = pthread_mutex_init(&queue->lock, NULL);
    if (error != 0) {
        destroyRunQueue(&queue->ring);
        errno = error;
        return -1;
    }
    queue->overflowHead = NULL;
    queue->overflowTail = NULL;
    queue->overflowCount = 0;
    return 0;
}

void destroyGlobalRunQueue(struct GlobalRunQueue* queue){
    if (queue != NULL) {
        pthread_mutex_destroy(&queue->lock);
        destroyRunQueue(&queue->ring);
    }
}

int isGlobalRunQueueEmpty(struct GlobalRunQueue* queue){
    if (queue == NULL) {
        return 1;
    }
    pthread_mutex_lock(&queue->lock);
    int empty = queue->overflowHead == NULL && isRunQueueEmpty(&queue->ring);
    pthread_mutex_unlock(&queue->lock);
    return empty;
}

int enqueueGlobalRunQueue(struct GlobalRunQueue* queue, struct GreenThread* gt){
    if (queue == NULL || gt == NULL) {
        errno = EINVAL;
        return -1;
    }

    pthread_mutex_lock(&queue->lock);
    // Once overflow starts, new tasks join the backlog in FIFO order.
    if (queue->overflowHead != NULL || enqueueRunQueue(&queue->ring, gt) != 0) {
        gt->overflowNext = NULL;
        if (queue->overflowTail == NULL) {
            queue->overflowHead = gt;
        } else {
            queue->overflowTail->overflowNext = gt;
        }
        queue->overflowTail = gt;
        queue->overflowCount++;
    }
    pthread_mutex_unlock(&queue->lock);
    return 0;
}

static struct GreenThread* dequeueLocked(struct GlobalRunQueue* queue){
    struct GreenThread* gt = stealRunQueue(&queue->ring);
    if (gt != NULL || queue->overflowHead == NULL) {
        return gt;
    }

    gt = queue->overflowHead;
    queue->overflowHead = gt->overflowNext;
    if (queue->overflowHead == NULL) {
        queue->overflowTail = NULL;
    }
    queue->overflowCount--;
    gt->overflowNext = NULL;
    return gt;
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
    if (queue == NULL || local == NULL || local == &queue->ring) {
        return NULL;
    }

    pthread_mutex_lock(&queue->lock);
    struct GreenThread* first = dequeueLocked(queue);
    if (first != NULL) {
        size_t extra = (runQueueSize(&queue->ring) + queue->overflowCount) / 2;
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
