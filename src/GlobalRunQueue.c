#include "mnscheduler/GlobalRunQueue.h"
#include "mnscheduler/RunQueue.h"

#include <assert.h>
#include <errno.h>

int initGlobalRunQueue(struct GlobalRunQueue* queue){
    if (queue == NULL) {
        errno = EINVAL;
        return -1;
    }
    int error = pthread_mutex_init(&queue->lock, NULL);
    if (error != 0) {
        errno = error;
        return -1;
    }
    queue->head = NULL;
    queue->tail = NULL;
    queue->count = 0;
    return 0;
}

void destroyGlobalRunQueue(struct GlobalRunQueue* queue){
    if (queue != NULL) {
        pthread_mutex_destroy(&queue->lock);
    }
}

int isGlobalRunQueueEmpty(struct GlobalRunQueue* queue){
    if (queue == NULL) {
        return 1;
    }
    pthread_mutex_lock(&queue->lock);
    int empty = queue->head == NULL;
    pthread_mutex_unlock(&queue->lock);
    return empty;
}

int enqueueGlobalRunQueue(struct GlobalRunQueue* queue, struct GreenThread* gt){
    if (queue == NULL || gt == NULL) {
        errno = EINVAL;
        return -1;
    }

    pthread_mutex_lock(&queue->lock);
    gt->globalQueueNext = NULL;
    if (queue->tail == NULL) {
        queue->head = gt;
    } else {
        queue->tail->globalQueueNext = gt;
    }
    queue->tail = gt;
    queue->count++;
    pthread_mutex_unlock(&queue->lock);
    return 0;
}

static struct GreenThread* dequeueLocked(struct GlobalRunQueue* queue){
    struct GreenThread* gt = queue->head;
    if (gt == NULL) {
        return NULL;
    }

    queue->head = gt->globalQueueNext;
    if (queue->head == NULL) {
        queue->tail = NULL;
    }
    queue->count--;
    gt->globalQueueNext = NULL;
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
