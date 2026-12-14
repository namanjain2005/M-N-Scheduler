# Scheduler correctness arguments

The arguments below cover the C11 ordering of the worker deques and the
scheduler transitions that depend on it.

## Proof boundaries

- During a run, only the owner of a local deque writes its `bottom` and
  slots. Other workers can claim work from `top`. Before startup, submitters
  can seed the deques under `globalLock`. Startup takes that mutex before
  creating workers, and each worker passes through it before dispatching.
  Submissions from outside a running VM go to the shared queue. The manual
  runner is for a quiescent VM.
  [VM.c](../src/VM.c) · [Worker.c](../src/Worker.c)
- `globalLock` protects the shared ring, overflow list, external admission,
  and lifecycle transitions. The event path can take it while holding
  `eventLock` to post a wakeup. Dispatch polls events before checking the
  shared queue. The local deque paths use C11 atomics.
- The VM and its queues live until workers and external callers have
  finished. The active count fits in its counter. A steal attempt cannot
  remain suspended across a full cycle of the victim's `size_t` top counter.
  The fixed ring capacity is below half of the index range. The local
  algorithm uses no mutex. Its progress depends on the implementation of
  the atomic index and slot types.
- A task can set `READY` or `WAITING` while it still owns its stack. The
  scheduler publishes it after the context switch, as described in §2 and
  §3. [GreenThread.c](../src/GreenThread.c)

## 1. A thief cannot take a new entry before publication

The owner writes the task's integer-encoded pointer into the slot, executes
a release fence, then advances `bottom`. A thief reads `bottom` with acquire
ordering before reading the slot. C11 §7.17.4 ¶3 makes the release fence
synchronize with an acquire load that reads that publication, or a write
in the hypothetical release sequence headed by it. The owner can lower
`bottom` later and a thief that acquires that same-owner store still
sees the earlier initialization for any entry the store leaves visible.
Preloaded tasks are also ordered by the startup handoff.
[RunQueue.c](../src/RunQueue.c#L52) ·
[C11 draft N1570 §7.17.4](https://www.sigbus.info/n1570#7.17.4)

For a push at logical index `i`, a thief sampling the old `bottom == i`
can only claim entries with indices below `i`. A thief sampling the new
`bottom == i + 1` may claim index `i` once it reaches `top`. The slot is
already published at that point. A thief can claim older work while the
owner prepares this push.

## 2. Two workers cannot claim the same ready entry

**One claim per position.** A thief must CAS `top` from its sampled
position to the next position. Of competing thieves sampling the same
position, only one can succeed. The owner normally removes the newest
entry by lowering `bottom`. When it reaches the final entry, it competes
for that same `top` CAS. The paired sequentially consistent fences around
the owner's and thief's index observations are the Chase–Lev protocol for
keeping these cases consistent. Suppose the owner lowers `bottom` to
`i` to pop slot `i`, while a thief samples `top == i` and attempts to
claim that same publication.

| Order of the sequentially consistent fences | What is forced |
| --- | --- |
| Owner fence first | The thief's `bottom` load sees the owner's reduction to `i` or a later write. The reduction excludes slot `i`. If an owner pop without a CAS is followed by a later write that exposes `i` again, that write publishes a new entry there. |
| Thief fence first | The successful CAS that established `top == i` precedes the thief fence through its acquire load. The owner's post-fence load therefore sees `top >= i` in logical index order. At equality the owner needs the same CAS to claim `i`. Above it, the owner has no entry to return for this pop. If `i` is the initial top, there is no earlier top for the owner to read. |

This uses the C11 rules for a load after an SC fence and for a store and
load separated by two ordered SC fences. The comparisons in the table use
logical indices. The code uses unsigned distances so crossing zero leaves
the comparison intact within the ring's distance bound.
[RunQueue.c](../src/RunQueue.c#L72) ·
[C11 draft N1570 §7.17.3](https://www.sigbus.info/n1570#7.17.3) ·
[Lê et al., *Correct and Efficient Work-Stealing for Weak Memory Models*, §5](https://fzn.fr/readings/ppopp13.pdf)

**Reused slots.** A victim ring slot at the sampled `top` cannot be reused
while that index remains current. Freeing the oldest slot requires a thief
or the last-item owner pop to advance `top`. A delayed thief can still read
the reused slot if another claimant advanced `top`, in which case its CAS
with the old index fails. If the delayed thief itself wins the old claim,
the owner's acquire load of the advanced `top` must follow that claim
before allowing reuse for a later lap. The thief's slot load precedes its
CAS. For reuse, the owner's acquire reads that CAS or a later RMW in its
release sequence. Atomic read/write coherence then prevents the thief
from reading that later overwrite. This is why the slot is read before
the CAS and the loaded integer becomes a pointer only after success.

**Partial batches.** The thief first claims one task for dispatch. For
each additional task, it samples `top` and `bottom` again and runs the
same single-entry CAS. It stops on an empty or inconsistent snapshot, an
intervening claim, or its capacity limit. This matters because an owner
can remove newest entries while leaving `top` unchanged. The successful
CAS operations give the thief exclusive ownership of the entries it copies
into its own free slots. It publishes those slots together with a release
fence and one `bottom` update. A thief of that destination can claim them
only after this publication. Each copied task remains marked `queued`.
The destination owner is in the transfer throughout, so the destination's
`bottom` is fixed while peers can only increase its free space. Every
successful extra claim becomes one private entry, and the final publish
moves exactly the copied entries into the destination. The first claim
goes straight to dispatch. For example, with `[A, B, C, D, E]`, after the
thief takes `A`, the owner can pop `E, D, C` while leaving `top` unchanged.
The thief can then take `B`, and its next sample rejects `C` unless the
owner has since published a new entry there. The original sample sets a
size limit for the sequence of claims. [RunQueue.c](../src/RunQueue.c#L131)

**One enqueue per ready transition.** A fresh task's `queued` flag and
active count are set before it becomes visible. For an existing task, the
yield or wake path claims the right to enqueue by changing `queued` from
zero to one. Only the worker that wins the queue claim clears `queued`
before dispatch. A batch can temporarily hold tasks between queues, and a
publisher can temporarily hold a task before enqueue. Both keep exclusive
ownership of those tasks until publication. The shared queue applies the
same task ownership rules with its mutations serialized by `globalLock`.
[VM.c](../src/VM.c) · [Worker.c](../src/Worker.c)

## 3. A parked stack cannot be resumed before its context is saved

For one park, define two completion events. **S** is the scheduler reaching
`vm_complete_park()` after the context switch returned with `WAITING`.
**E** is the event handler reaching the same function after detaching the
registration and recording readiness or an error. A successfully registered
wait has at most one E because detachment clears the active slot under
`eventLock` and later deliveries must match both active slot and generation.
The worker has one S for that park. [Worker.c](../src/Worker.c#L93) ·
[VM.c](../src/VM.c#L443) · [VM.c](../src/VM.c#L616)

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
then passes the result to the next worker through the shared queue's
`globalLock`. [VM.c](../src/VM.c#L136) · [GreenThread.c](../src/GreenThread.c#L140) ·
[C11 draft N1570 §7.17.3](https://www.sigbus.info/n1570#7.17.3)

**Failed park.** When `swapcontext()` returns an error on the green stack,
S never happened. `vm_abort_park()` takes `eventLock` and either removes the
active registration or follows an E that already acted as the first arrival.
After rollback, the active record is gone and neither branch has assigned
publication rights. The calling green thread is still running and returns
the original error. [GreenThread.c](../src/GreenThread.c#L162) ·
[VM.c](../src/VM.c#L552)

The generation check assumes an old kernel event cannot survive until the
same slot reuses the same 32-bit generation. The counter and this bound are
part of the event identity contract. [VM.c](../src/VM.c#L398) ·
[VM.c](../src/VM.c#L616)

## 4. A full ready ring cannot discard an admitted task

Let `R` be entries in the global ring in dequeue order, and `O` entries in
the overflow list in traversal order. The invariant is that the abstract
global FIFO equals `R ++ O`, where `++` is sequence concatenation. Both
start empty. Each critical section under `globalLock` preserves the invariant.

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
entries. Submissions from outside a running VM use the same shared path.
A spawn to a local deque can return `EAGAIN` when its capacity check sees
a full deque. In that case, the enqueue writes no slot and spawn rolls back
its active count reservation before returning. [VM.c](../src/VM.c) ·
[Worker.c](../src/Worker.c)

## 5. A submission cannot slip past the idle shutdown decision

The active count includes published tasks, running tasks, parked tasks,
and local admissions in progress. A task retires when its worker processes
`DONE`.

| Source of new work | How it interacts with idle shutdown |
| --- | --- |
| External submitter | Admission and the final idle check take `globalLock`. If admission wins, the recheck sees its increment or a later count. If shutdown wins, a submitter observing `VM_STOPPING` gets `ESHUTDOWN`. |
| Running task in this VM | Its parent remains counted throughout the spawn. The child is counted before the tail is published, so a thief can finish it immediately without dropping the count below the number of live tasks. The count cannot reach zero through this transition. |

Before each run the startup gate orders any preloaded admissions before
worker count checks. During a run, the only way to admit work from zero is
the external path, which also orders that increment before a later idle
recheck under the lock. When the VM returns to `VM_IDLE` after joins,
submissions belong to the next run. A shutdown caused by a runtime error
can leave admitted work pending for teardown. [VM.c](../src/VM.c) ·
[Worker.c](../src/Worker.c)

**Partial startup.** The creator holds `globalLock` across the creation
loop and records the number of created workers. Every worker checks the
run state after acquiring that lock. If a creation fails, the state is
`VM_STOPPING` before any worker gets past the gate, so none dispatches.
Each started worker decrements `liveWorkers` under the lock on exit.
`vm_run()` waits for zero and attempts every corresponding join before
returning. [VM.c](../src/VM.c) · [Worker.c](../src/Worker.c)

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
or returns. [Worker.c](../src/Worker.c#L140)

## 7. Forced interleavings

The [probe driver](../tests/run_queue_probes.c) compiles the production deque
with pause points that are disabled in a regular build. Pthreads and
barriers force each ordering.

| Forced pause | Required observation |
| --- | --- |
| Push has written its slot and the owner has yet to advance `bottom` | A thief claims older work and sees the new slot as unavailable. After publication it claims the new entry. |
| Thief has sampled the indices and the owner wins the last entry | After rollover and reuse of the single physical slot, the delayed thief fails its old-index CAS. The replacement is claimed once. |
| Thief has sampled the indices and another thief wins | The delayed thief fails the same stale CAS even after the owner reuses the slot. |
| Owner has lowered `bottom` and pauses immediately before the last-item CAS | A thief that already sampled the old `bottom` wins the CAS. The owner returns empty. |
| Batch thief owns `A` and the owner pops `E, D, C` | The batch returns `A` and publishes only `B`. |
| Batch thief has copied its extra tasks and the destination tail is still unpublished | Peers cannot claim the copies from either queue. After publication, both copies can be claimed at the destination. |

Run the probes and the ordinary scheduler stress test on Linux.

```sh
work=$(mktemp -d)
gcc -O2 -std=gnu11 -pthread -Iinclude tests/run_queue_probes.c -o "$work/probes"
timeout 10s "$work/probes"
make -B test
```

The barriers make the pauses repeatable and introduce their own ordering.
The tests check the forbidden outcomes under those schedules. The C11
argument above covers the ordering of the production deque without those
barriers.
