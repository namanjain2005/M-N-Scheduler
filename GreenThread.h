#include<ucontext.h>

struct GreenThread{

    int id;
    int state;

    // struct GreenThread* next; i am using array then do i need this ? 
    void* stack; // stack mem
    int stack_size;
    
    ucontext_t context; // registers + stack pointer + program counter

};
