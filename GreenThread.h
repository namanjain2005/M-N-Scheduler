#ifndef GREEN_THREAD_H
#define GREEN_THREAD_H

#include <stddef.h>
#include <stdatomic.h>
#include <sys/types.h>
#include <ucontext.h>

struct Worker;
struct VM;
struct GreenThread;

#define GT_DEFAULT_STACK_SIZE (64 * 1024)

typedef void (*GreenThreadFn)(void* arg);
//okay this just to do strategy pattern if you see many ways to register wait but our main
//loop should not be worried it would get that dependency injected in it will just do it 
//and btw this how you do strategy/DI in c
typedef int (*GreenThreadWaitRegistrar)(struct VM* vm, struct GreenThread* gt, void* arg);

enum GreenThreadState {
    READY,
    RUNNING,
    WAITING,
    DONE
};

struct GreenThread {
    int id;
    enum GreenThreadState state;
    atomic_int queued;
    // struct GreenThread* next; i am using array then do i need this ? 
    void* stack; // stack mem
    size_t stack_size;
    GreenThreadFn fn;
    void* arg;
    ucontext_t context; // registers + stack pointer + program counter + other stuff
};

struct GreenThread* gt_create(int id, GreenThreadFn fn, void* arg);
void gt_destroy(struct GreenThread* gt);
struct Worker* gt_current_worker(void);
int gt_current_worker_id(void);
void gt_run_on_worker(struct Worker* worker, struct GreenThread* gt);
int gt_spawn(GreenThreadFn fn, void* arg);
void gt_mark_ready(struct GreenThread* gt);
void gt_yield(void);
int gt_yield_and_wait(GreenThreadWaitRegistrar registrar, void* arg);
void gt_sleep_ms(int milliseconds);
int gt_wait_readable(int fd);
ssize_t gt_read(int fd, void* buffer, size_t size);
int gt_current_thread_id(void);

#endif
