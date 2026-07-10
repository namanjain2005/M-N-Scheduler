#ifndef GREEN_THREAD_H
#define GREEN_THREAD_H

#include <stddef.h>
#include <sys/types.h>
#include <ucontext.h>

struct Worker;

#define GT_DEFAULT_STACK_SIZE (64 * 1024)

typedef void (*GreenThreadFn)(void* arg);

enum GreenThreadState {
    READY,
    RUNNING,
    WAITING,
    DONE
};

struct GreenThread {
    int id;
    enum GreenThreadState state;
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
void gt_yield(void);
void gt_sleep_ms(int milliseconds);
int gt_wait_readable(int fd);
ssize_t gt_read(int fd, void* buffer, size_t size);
int gt_current_thread_id(void);

#endif
