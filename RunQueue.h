#include "GreenThread.h"
#include <stdint.h>
#include<pthread.h>

#define MAX_QUEUE_SIZE 100

struct RunQueue{
    //TODO :This would may be some sort of priority queue in future
    pthread_mutex_t lock;
    uint32_t head;
    uint32_t tail;
    struct GreenThread* Que[MAX_QUEUE_SIZE];
};

void initRunQueue(struct RunQueue* rq);
bool isRunQueueEmpty(struct RunQueue* rq);
bool isRunQueueFull(struct RunQueue* rq);
int enqueueRunQueue(struct RunQueue* rq, struct GreenThread* gt);
struct GreenThread* dequeueRunQueue(struct RunQueue* rq);

