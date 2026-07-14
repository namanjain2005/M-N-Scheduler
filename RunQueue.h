#ifndef RUN_QUEUE_H
#define RUN_QUEUE_H

#include "GreenThread.h"
#include <stdbool.h>
#include <stdint.h>
#include <pthread.h>

#define MAX_QUEUE_SIZE 512

struct RunQueue{
    // TODO : implement chase-lev deque read about it then implement
    pthread_mutex_t lock;
    uint32_t head;
    uint32_t tail;
    struct GreenThread* Que[MAX_QUEUE_SIZE];
};

void initRunQueue(struct RunQueue* rq);
void destroyRunQueue(struct RunQueue* rq);
bool isRunQueueEmpty(struct RunQueue* rq);
bool isRunQueueFull(struct RunQueue* rq);
int enqueueRunQueue(struct RunQueue* rq, struct GreenThread* gt);
struct GreenThread* dequeueRunQueue(struct RunQueue* rq);

#endif
