#include "RunQueue.h"

#define MAX_RUNQUEUES 4 // 4 run queues for 4 cores ig ?? should make it dynamic later

struct VM{
    struct RunQueue* runQueue[MAX_RUNQUEUES];
    //OS threads array for each run queue
    pthread_t osThreads[MAX_RUNQUEUES];
};

int initVM(struct VM* vm);
int schedule(struct VM* vm);//work steal may be implemented here later ??

