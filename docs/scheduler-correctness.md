# Scheduler correctness arguments

These are safety proofs for the scheduler in this repository. Each argument names a
forbidden outcome, states the assumptions, and shows which operation rules it
out. The VM proofs use induction over scheduler transitions. An invariant
holds initially and survives every allowed transition, so it holds after any
finite sequence of transitions. If an outcome contradicts the invariant, it is
unreachable within that model. The deque publication argument also shows the
C11 memory ordering that applies when the deque is used on its own.

## Proof boundaries

- The VM arguments cover work admitted through `vm_spawn()` and then managed
  by the worker loop and event APIs. While workers can access the queues,
  their mutations hold the same VM-wide `queueLock`. The VM and its queues
  live until workers and external submissions have finished. Live task counts
  fit in their counters.
- `eventLock` protects waiter records, their generations, and the choice of
  which event or cancellation consumes a registration. The event path can
  take `queueLock` to publish a wakeup. The dispatch path polls events before
  it takes `queueLock`. [Worker.c](../Worker.c#L152) · [VM.c](../VM.c#L577)
- Queue membership and context ownership are the proof state. A green thread
  can write `READY` in `gt_yield()` or `WAITING` during registration while
  it still owns its stack. The worker and event paths transfer ownership at
  the boundaries proved below. [GreenThread.c](../GreenThread.c#L125) ·
  [GreenThread.c](../GreenThread.c#L140)

## 1. A thief cannot take a new entry before publication

### In the running VM

Let `P` be a successful enqueue of one particular ready entry, and let `S`
be a second worker's attempt to steal that entry. Both operations take
`queueLock`. There are two possible orders for their critical sections.

| Order | Consequence |
| --- | --- |
| `S` takes the lock first | It sees the queue before `P` adds the entry. Any successful steal takes work already present in the queue. |
| `P` takes the lock first | It writes the slot and updates `bottom` before unlocking. A worker that later acquires the lock sees those writes before it reads the queue. |

The enqueue updates the slot and `bottom` before it releases the lock. For a
new spawn, it also sets `queued` and increments the active count before
unlocking. The thief claims and removes an entry under that lock. Therefore
the new entry can first be claimed after it has been published. Another worker
can run it as soon as the lock is released, including while the submitting
thread is returning from `vm_spawn()`. Initialize task arguments before
calling `vm_spawn()`. [VM.c](../VM.c#L229) · [Worker.c](../Worker.c#L139) ·
[C11 draft N1570 §5.1.2.4](https://www.sigbus.info/n1570#5.1.2.4)

### C11 ordering inside the standalone deque

The standalone contract gives one owner the bottom end while thieves operate
on the top. First consider an empty deque at logical index `i`, with one
owner push and one steal attempt. The owner executes this publication sequence.
[RunQueue.h](../RunQueue.h#L26) · [RunQueue.c](../RunQueue.c#L48)

```c
atomic_store_explicit(&rq->buffer[bottom & (rq->capacity - 1)],
                      (uintptr_t)(void *)gt, memory_order_relaxed);
atomic_thread_fence(memory_order_release);
atomic_store_explicit(&rq->bottom.value, bottom + 1, memory_order_relaxed);
```

The thief loads `bottom` with acquire ordering before reading a slot. If it
observes the empty bound `i` for `top == i`, its count is zero and it returns
`NULL`. If it observes the bound `i + 1` written by the push, the acquire
load reads from the relaxed store after the release fence. C11 §7.17.4
paragraph 3 then gives this ordering.
[RunQueue.c](../RunQueue.c#L97) · [C11 draft N1570 §7.17.4](https://www.sigbus.info/n1570#7.17.4)

```text
store task in slot
  → sequenced before release fence
  → synchronizes with thief's acquire load of bottom
  → sequenced before thief's slot load
```

The slot store therefore happens before the thief loads the slot. C11 atomic
coherence makes the slot load see that store or a later one. With the single
push in this case, that identifies the pushed value. The general takeaway is
that the `bottom` update exposes a slot whose contents have already been
published. An older entry can be stolen while the owner prepares a newer one.
The final CAS on `top` is the thief's claim, after the availability check and
the slot read. [RunQueue.c](../RunQueue.c#L97) ·
[C11 draft N1570 §5.1.2.4](https://www.sigbus.info/n1570#5.1.2.4)

For competing thieves that sampled the same `top`, the first successful CAS
changes it. A second CAS with the old expected value fails, provided the
counter has not made a full cycle during the delayed attempt. The owner uses
the same CAS when its pop sees the final item. The full standalone proof
also needs the paired sequentially consistent fences around the owner and
thief index observations, and must account for slot reuse and index rollover.
The VM proofs below use the queue lock for those interleavings. Figure 1 and
§5 give the reference ordering for the Chase–Lev C11 algorithm.
[RunQueue.c](../RunQueue.c#L66) · [Lê et al., *Correct and Efficient Work-Stealing for Weak Memory Models*](https://fzn.fr/readings/ppopp13.pdf)

## 2. Two workers cannot claim the same ready entry

**Invariant.** At a queue-lock boundary, an admitted task with `queued == 1`
has one entry across the local queues, global ring, and overflow list. If a
worker claims that entry, it removes it and clears `queued` before unlocking.

**Base case.** An empty VM has zero entries. A successful spawn inserts the
fresh task and sets its queue flag in one critical section.

**Inductive step.** A worker removes the entry it dispatches under the lock.
A second worker acquires the lock after that removal, so it cannot claim that
entry.
After saving a yielded context, its worker changes `queued` from zero to one
with a CAS and inserts in either the local deque or the global path. An event
wakeup uses the same queue-flag check after it earns the handoff in §3.
A failed queue-flag CAS adds zero entries. [Worker.c](../Worker.c#L168) ·
[Worker.c](../Worker.c#L230) · [VM.c](../VM.c#L133) · [VM.c](../VM.c#L229)

**Batch steal.** With `n > 0` victim entries, the worker claims the oldest one
for dispatch and transfers up to `(n - 1) / 2` more, using integer division
and capping the transfer at the destination's free capacity. Under exclusive
access to both deques, it copies those extra entries into free destination
slots and advances the victim's `top` once past the claimed batch. At unlock,
each transferred entry is present only in the destination and stays queued.
The worker clears only the immediately dispatched entry's flag. The batch
therefore preserves the invariant, including when an index wraps.
[RunQueue.c](../RunQueue.c#L121) · [Worker.c](../Worker.c#L139)

## 3. A parked stack cannot be resumed before its context is saved

For one park, define two completion events. **S** is the scheduler reaching
`vm_complete_park()` after the context switch returned with `WAITING`.
**E** is the event handler reaching the same function after detaching the
registration and recording readiness or an error. A successfully registered
wait has at most one E because detachment clears the active slot under
`eventLock` and later deliveries must match both active slot and generation.
The worker has one S for that park. [Worker.c](../Worker.c#L106) ·
[VM.c](../VM.c#L404) · [VM.c](../VM.c#L577)

The running green thread initializes `parkHandoff` to false before it
registers. Each arrival exchanges true into the flag. The atomic exchanges
have one modification order and each reads the immediately preceding value.
The complete transition table for a registered park is:

| Arrivals before this step | Incoming arrival | Old flag | Effect |
| --- | --- | --- | --- |
| Neither | S or E | false | Record the first arrival. |
| S only | E | true | E may publish the ready entry. |
| E only | S | true | S may publish the ready entry. |
| Both | No arrival remains for this park | true | The single publication right has already been assigned. |

Only the second arrival obtains the publication right. Thus publication
implies both S and E, and §2 gives one claimant for that entry. If the scheduler
arrives first, its release exchange publishes the context save to the event
handler's acquire exchange. If the event arrives first, its release exchange
publishes the event result to the scheduler's acquire exchange. The enqueue
then passes the result to the next worker through `queueLock`.
[VM.c](../VM.c#L123) · [GreenThread.c](../GreenThread.c#L140) ·
[C11 draft N1570 §7.17.3](https://www.sigbus.info/n1570#7.17.3)

**Failed park.** When `swapcontext()` returns an error on the green stack,
S never happened. `vm_abort_park()` takes `eventLock` and either removes the
active registration or follows an E that already acted as the first arrival.
After rollback, the active record is gone and neither branch has assigned
publication rights. The calling green thread is still running and returns
the original error. [GreenThread.c](../GreenThread.c#L162) ·
[VM.c](../VM.c#L513)

The generation check assumes an old kernel event cannot survive until the
same slot reuses the same 32-bit generation. The counter and this bound are
part of the event identity contract. [VM.c](../VM.c#L359) ·
[VM.c](../VM.c#L585)

## 4. A full ready ring cannot discard an admitted task

Let `R` be entries in the global ring in dequeue order, and `O` entries in
the overflow list in traversal order. The invariant is that the abstract
global FIFO equals `R ++ O`, where `++` is sequence concatenation. Both
start empty. Each queue-lock critical section preserves the invariant.

| Operation | Effect on `R ++ O` |
| --- | --- |
| Enqueue with empty overflow and room in the ring | Append to `R`. |
| Enqueue with a full ring or existing overflow | Append to `O` through the task's existing `overflowNext` link. |
| Dequeue with a nonempty ring | Remove the head of `R`. |
| Dequeue with an empty ring and nonempty overflow | Remove the head of `O`. |

Each wakeup with a publication right and each yielded task that cannot rejoin
its local queue has one of these two insertion paths. The overflow path
already owns the task and requires no extra allocation. Therefore queue
pressure alone cannot discard it, and a new arrival stays behind older global
entries. Admission of new work is separate. `vm_spawn()` can return
`EAGAIN` if its selected local deque is full, before counting the task as
accepted. [VM.c](../VM.c#L93) · [VM.c](../VM.c#L229) ·
[Worker.c](../Worker.c#L235)

## 5. A submission cannot slip past the idle shutdown decision

**Invariant.** During an ordinary run, the active count equals admitted
tasks minus retired tasks. A task is retired when its worker processes
`DONE`. Waiting tasks stay counted. Successful admission updates the queue
and count under `queueLock`. The transition to `VM_STOPPING` due to idleness
rechecks the count while holding that same lock. [VM.c](../VM.c#L229) ·
[Worker.c](../Worker.c#L197) · [Worker.c](../Worker.c#L230)

| Which critical section wins | What follows |
| --- | --- |
| Submission | If enqueue succeeds, the count is incremented before the lock is released. The idle recheck sees the task counted unless it has already been retired. |
| Idle shutdown | The worker observes zero under the lock and sets `VM_STOPPING`. A submission that then obtains the lock during that run returns `ESHUTDOWN`. |

These cases exhaust the ordering under the mutex. Therefore an ordinary run
cannot accept a task into the closing run after deciding it has no work. When
the VM goes back to `VM_IDLE` after its joins, submissions belong to the next
run. A runtime error is a separate shutdown path that reports a failure and
can leave pending work for teardown. [VM.c](../VM.c#L261)

**Partial startup.** The creator holds `queueLock` across the creation loop
and records the number of created workers in `liveWorkers`. Every worker
checks the run state after acquiring that lock. If any creation fails, the
state is `VM_STOPPING` before any worker gets past the gate, so none dispatches
a queued task. On exit, each started worker decrements `liveWorkers` once
while holding the lock and then releases it. `vm_run()` observes zero only
after it acquires that lock and attempts every corresponding join before it
returns. Thus the caller can destroy the VM after a startup failure without
freeing live scheduler state.
[VM.c](../VM.c#L261) · [Worker.c](../Worker.c#L215)

## 6. A busy local queue cannot suppress global checks indefinitely

The worker's countdown starts at 61, decreases once per runnable-work
search, and resets to 61 on the search where the global queue gets first
priority. Induction on the countdown gives a global-first attempt in any
61 consecutive completed searches by that worker. By §4, taking an item
from the global queue removes its oldest entry. If a ready item has `k`
global entries ahead and a worker keeps making completed searches, at most
`61 × (k + 1)` of that worker's subsequent searches are needed to select the
item or have another worker select it first. The bound is in scheduler
searches. A cooperative task can occupy its worker until it yields, parks,
or returns. [Worker.c](../Worker.c#L152)
