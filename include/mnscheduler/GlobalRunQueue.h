#ifndef GLOBAL_RUN_QUEUE_H
#define GLOBAL_RUN_QUEUE_H

#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdatomic.h>

#define GLOBAL_RUN_QUEUE_CAPACITY 16384

struct GreenThread;
struct RunQueue;

struct GlobalRunQueueEntry {
    struct GreenThread* thread;
    bool releaseOnClaim;
};

struct GlobalRunQueue {
    pthread_mutex_t lock;
    struct GlobalRunQueueEntry* buffer;
    size_t capacity;
    size_t head;
    size_t count;
    _Atomic size_t reserved; // Includes reservations for entries already in the buffer.
};

// Fixed capacity must be a power of two. Storage is allocated once at init.
int initGlobalRunQueue(struct GlobalRunQueue* queue, size_t capacity);
// Call after all users have finished. The caller manages task lifetimes.
void destroyGlobalRunQueue(struct GlobalRunQueue* queue);
int isGlobalRunQueueEmpty(struct GlobalRunQueue* queue);
// Reserve before admitting a task or parking a context that will need a slot.
// Returns -1 with EAGAIN at capacity.
int reserveGlobalRunQueueSlot(struct GlobalRunQueue* queue);
void releaseGlobalRunQueueSlot(struct GlobalRunQueue* queue);
// Publish using an existing reservation. If releaseOnClaim is false the
// caller retains the reservation across claims and releases it at retirement.
void enqueueReservedGlobalRunQueue(struct GlobalRunQueue* queue, struct GreenThread* gt,
                                  bool releaseOnClaim);
// Reserve and enqueue in one operation. The claim releases the reservation.
int enqueueGlobalRunQueue(struct GlobalRunQueue* queue, struct GreenThread* gt);
struct GreenThread* dequeueGlobalRunQueue(struct GlobalRunQueue* queue);
struct GreenThread* stealGlobalRunQueue(struct GlobalRunQueue* queue);
// Only the owner of local may call this. Claim up to half of the shared FIFO
// (rounded up). Return the first entry and append what fits to local.
struct GreenThread* stealHalfGlobalRunQueue(struct GlobalRunQueue* queue, struct RunQueue* local);

#endif
