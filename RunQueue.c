#include "GreenThread.h"
#include <stdint.h>
#include <pthread.h>
#include <stdbool.h>
#include "RunQueue.h"

void initRunQueue(struct RunQueue* rq){
    pthread_mutex_init(&rq->lock, NULL);
    rq->head = 0;
    rq->tail = 0;
}

bool isRunQueueEmpty(struct RunQueue* rq){
    return rq->head == rq->tail;
}

bool isRunQueueFull(struct RunQueue* rq){
    return (rq->tail + 1) % MAX_QUEUE_SIZE == rq->head;
}

int enqueueRunQueue(struct RunQueue* rq, struct GreenThread* gt){
    pthread_mutex_lock(&rq->lock);
    if(isRunQueueFull(rq)){
        pthread_mutex_unlock(&rq->lock);
        return -1; // Do you want to fail this early ? 
    }
    rq->Que[rq->tail] = gt;
    rq->tail = (rq->tail + 1) % MAX_QUEUE_SIZE;
    pthread_mutex_unlock(&rq->lock);
    return 0;
}

struct GreenThread* dequeueRunQueue(struct RunQueue* rq){
    pthread_mutex_lock(&rq->lock);
    if(isRunQueueEmpty(rq)){
        pthread_mutex_unlock(&rq->lock);
        return NULL;
    }
    struct GreenThread* gt = &rq->Que[rq->head];
    rq->head = (rq->head + 1) % MAX_QUEUE_SIZE;
    pthread_mutex_unlock(&rq->lock);
    return gt; 
}

