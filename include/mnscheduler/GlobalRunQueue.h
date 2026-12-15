#ifndef GLOBAL_RUN_QUEUE_H
#define GLOBAL_RUN_QUEUE_H

#include <pthread.h>
#include <stddef.h>

struct GreenThread;
struct RunQueue;

struct GlobalRunQueue {
    pthread_mutex_t lock;
    struct GreenThread* head;
    struct GreenThread* tail;
    size_t count;
};

int initGlobalRunQueue(struct GlobalRunQueue* queue);
// Call after all users have finished. The caller manages task lifetimes.
void destroyGlobalRunQueue(struct GlobalRunQueue* queue);
int isGlobalRunQueueEmpty(struct GlobalRunQueue* queue);
// Pushes and claims are safe for concurrent callers. Both claim operations
// remove the oldest shared entry. Enqueue links the task directly.
// The caller must hold the task's exclusive right to enqueue.
int enqueueGlobalRunQueue(struct GlobalRunQueue* queue, struct GreenThread* gt);
struct GreenThread* dequeueGlobalRunQueue(struct GlobalRunQueue* queue);
struct GreenThread* stealGlobalRunQueue(struct GlobalRunQueue* queue);
// Only the owner of local may call this. Claim up to half of the shared FIFO
// (rounded up). Return the first entry and append what fits to local.
struct GreenThread* stealHalfGlobalRunQueue(struct GlobalRunQueue* queue, struct RunQueue* local);

#endif
