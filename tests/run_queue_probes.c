#include "mnscheduler/RunQueue.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>

#define REQUIRE(condition) do { \
    if (!(condition)) { \
        fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition); \
        abort(); \
    } \
} while (0)

enum Stage {
    BEFORE_PUSH_PUBLISH,
    BEFORE_STEAL_SLOT_READ,
    BEFORE_OWNER_LAST_CLAIM,
    AFTER_BATCH_FIRST_CLAIM,
    BEFORE_BATCH_PUBLISH,
};

enum Operation { PUSH, POP, STEAL, STEAL_HALF };

struct Probe {
    pthread_barrier_t barrier;
    pthread_t actor;
    enum Stage stage;
    enum Operation operation;
    struct RunQueue* watched;
    struct RunQueue* victim;
    struct RunQueue* local;
    struct GreenThread* task;
    struct GreenThread* claimed;
};

static _Thread_local struct Probe* activeProbe;

static void rendezvous(struct Probe* probe){
    int result = pthread_barrier_wait(&probe->barrier);
    REQUIRE(result == 0 || result == PTHREAD_BARRIER_SERIAL_THREAD);
}

static void pauseAt(enum Stage stage, struct RunQueue* queue){
    struct Probe* probe = activeProbe;
    if (probe != NULL && probe->stage == stage && probe->watched == queue) {
        activeProbe = NULL;
        rendezvous(probe);
        rendezvous(probe);
    }
}

// Compile the production algorithm with pauses at its actual operation boundaries.
#define RUN_QUEUE_PROBE(stage, queue) pauseAt(stage, queue)
#include "../src/RunQueue.c"

static void* act(void* arg){
    struct Probe* probe = arg;
    activeProbe = probe;
    switch (probe->operation) {
        case PUSH:
            REQUIRE(enqueueRunQueue(probe->victim, probe->task) == 0);
            break;
        case POP:
            probe->claimed = dequeueRunQueue(probe->victim);
            break;
        case STEAL:
            probe->claimed = stealRunQueue(probe->victim);
            break;
        case STEAL_HALF:
            probe->claimed = stealHalfRunQueue(probe->victim, probe->local);
            break;
    }
    REQUIRE(activeProbe == NULL);
    return NULL;
}

static void startProbe(struct Probe* probe){
    REQUIRE(pthread_barrier_init(&probe->barrier, NULL, 2) == 0);
    REQUIRE(pthread_create(&probe->actor, NULL, act, probe) == 0);
    rendezvous(probe);
}

static void finishProbe(struct Probe* probe){
    rendezvous(probe);
    REQUIRE(pthread_join(probe->actor, NULL) == 0);
    REQUIRE(pthread_barrier_destroy(&probe->barrier) == 0);
}

static void checkPushPublication(void){
    struct RunQueue queue;
    struct GreenThread tasks[2] = {0};
    REQUIRE(initRunQueue(&queue, 2) == 0);
    REQUIRE(enqueueRunQueue(&queue, &tasks[0]) == 0);
    struct Probe probe = {.stage = BEFORE_PUSH_PUBLISH, .operation = PUSH,
        .watched = &queue, .victim = &queue, .task = &tasks[1]};
    startProbe(&probe);
    REQUIRE(stealRunQueue(&queue) == &tasks[0]);
    REQUIRE(stealRunQueue(&queue) == NULL);
    finishProbe(&probe);
    REQUIRE(stealRunQueue(&queue) == &tasks[1]);
    REQUIRE(stealRunQueue(&queue) == NULL);
    destroyRunQueue(&queue);
}

static void checkLastEntryAndSlotReuse(bool ownerWins){
    struct RunQueue queue;
    struct GreenThread tasks[2] = {0};
    REQUIRE(initRunQueue(&queue, 1) == 0);
    atomic_store(&queue.top.value, SIZE_MAX);
    atomic_store(&queue.bottom.value, SIZE_MAX);
    REQUIRE(enqueueRunQueue(&queue, &tasks[0]) == 0);
    struct Probe probe = {.stage = BEFORE_STEAL_SLOT_READ, .operation = STEAL,
        .watched = &queue, .victim = &queue};
    startProbe(&probe);
    struct GreenThread* winner = ownerWins ? dequeueRunQueue(&queue) : stealRunQueue(&queue);
    REQUIRE(winner == &tasks[0]);
    REQUIRE(enqueueRunQueue(&queue, &tasks[1]) == 0);
    finishProbe(&probe);
    REQUIRE(probe.claimed == NULL);
    REQUIRE(dequeueRunQueue(&queue) == &tasks[1]);
    REQUIRE(stealRunQueue(&queue) == NULL);
    destroyRunQueue(&queue);
}

static void checkThiefWinsAgainstOwner(void){
    struct RunQueue queue;
    struct GreenThread task = {0};
    REQUIRE(initRunQueue(&queue, 1) == 0);
    REQUIRE(enqueueRunQueue(&queue, &task) == 0);
    struct Probe thief = {.stage = BEFORE_STEAL_SLOT_READ, .operation = STEAL,
        .watched = &queue, .victim = &queue};
    struct Probe owner = {.stage = BEFORE_OWNER_LAST_CLAIM, .operation = POP,
        .watched = &queue, .victim = &queue};
    startProbe(&thief);
    startProbe(&owner);
    finishProbe(&thief);
    REQUIRE(thief.claimed == &task);
    finishProbe(&owner);
    REQUIRE(owner.claimed == NULL);
    REQUIRE(isRunQueueEmpty(&queue));
    destroyRunQueue(&queue);
}

static void checkOwnerShrinksBatch(void){
    struct RunQueue victim, local;
    struct GreenThread tasks[5] = {0};
    REQUIRE(initRunQueue(&victim, 8) == 0);
    REQUIRE(initRunQueue(&local, 4) == 0);
    for (int i = 0; i < 5; i++) {
        REQUIRE(enqueueRunQueue(&victim, &tasks[i]) == 0);
    }
    struct Probe probe = {.stage = AFTER_BATCH_FIRST_CLAIM, .operation = STEAL_HALF,
        .watched = &victim, .victim = &victim, .local = &local};
    startProbe(&probe);
    REQUIRE(dequeueRunQueue(&victim) == &tasks[4]);
    REQUIRE(dequeueRunQueue(&victim) == &tasks[3]);
    REQUIRE(dequeueRunQueue(&victim) == &tasks[2]);
    REQUIRE(atomic_load(&victim.top.value) == 1);
    finishProbe(&probe);
    REQUIRE(probe.claimed == &tasks[0]);
    REQUIRE(dequeueRunQueue(&local) == &tasks[1]);
    REQUIRE(dequeueRunQueue(&local) == NULL);
    REQUIRE(dequeueRunQueue(&victim) == NULL);
    destroyRunQueue(&local);
    destroyRunQueue(&victim);
}

static void checkBatchPublication(void){
    struct RunQueue victim, local;
    struct GreenThread tasks[5] = {0};
    REQUIRE(initRunQueue(&victim, 8) == 0);
    REQUIRE(initRunQueue(&local, 4) == 0);
    for (int i = 0; i < 5; i++) {
        REQUIRE(enqueueRunQueue(&victim, &tasks[i]) == 0);
    }
    struct Probe probe = {.stage = BEFORE_BATCH_PUBLISH, .operation = STEAL_HALF,
        .watched = &local, .victim = &victim, .local = &local};
    startProbe(&probe);
    REQUIRE(stealRunQueue(&local) == NULL);
    REQUIRE(stealRunQueue(&victim) == &tasks[3]);
    finishProbe(&probe);
    REQUIRE(probe.claimed == &tasks[0]);
    REQUIRE(stealRunQueue(&local) == &tasks[1]);
    REQUIRE(stealRunQueue(&local) == &tasks[2]);
    REQUIRE(stealRunQueue(&local) == NULL);
    REQUIRE(dequeueRunQueue(&victim) == &tasks[4]);
    REQUIRE(stealRunQueue(&victim) == NULL);
    destroyRunQueue(&local);
    destroyRunQueue(&victim);
}

int main(void){
    checkPushPublication();
    checkLastEntryAndSlotReuse(true);
    checkLastEntryAndSlotReuse(false);
    checkThiefWinsAgainstOwner();
    checkOwnerShrinksBatch();
    checkBatchPublication();
    puts("PASS 6 deque probes");
    return 0;
}
