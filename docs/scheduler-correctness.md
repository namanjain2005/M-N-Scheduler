# Scheduler correctness arguments

The scheduler must preserve one execution owner per green thread, keep every
admitted task accounted for, and resume a parked context only after both the
context save and the wakeup. Each invariant below states its base case and
the operations that can change it. Progress claims state the conditions under
which a worker or the kernel must make progress.

## Assumptions and notation

- During a run, one worker owns each local deque. Its owner writes the slots
  and `bottom`. Peers can advance `top`. Before startup, `lifecycleLock`
  serializes submitters that seed local queues and hands them off to workers.
  External submissions during the run use the shared queue. The manual runner
  and standalone queue tests operate under their respective ownership rules.
  [VM admission](../src/VM.c#L340) · [Worker startup](../src/Worker.c#L168)
- The VM outlives its workers and external callers. Callers use the wait and
  ready helpers for their intended state transitions, and coordinate ownership
  of the FDs they use. The runtime relies on its Linux target's epoll,
  eventfd, and context switching behavior, including transferring a saved
  context to a different worker.
- Logical indices lift the stored `size_t` counters to integers. Capacity
  `C` is a power of two below half the counter range. An outstanding
  top claim must finish before the same numeric top recurs after a full
  cycle. Likewise, a stale epoll event must expire before its slot repeats
  the same 32-bit generation, and a park snapshot must span fewer than
  2^64 work notifications. The task and waiter counts fit their types.
- The deque arguments use C11 happens-before, per-object modification order,
  and the total order of sequentially consistent (SC) operations and fences.
  The shared FIFO uses its own mutex. Admission takes `lifecycleLock` before
  the shared queue lock. Event delivery can take the shared queue lock or
  `idleLock` under `eventLock`. The blocking poller releases `idleLock`
  before acquiring `eventLock` or waiting in epoll.
  [C11 draft N1570 §5.1.2.4](https://www.sigbus.info/n1570#5.1.2.4) ·
  [C11 draft N1570 §7.17.3](https://www.sigbus.info/n1570#7.17.3)

## 1. The local ring bounds and publishes its entries

**Invariant.** Between owner operations, the live interval `[top, bottom)`
has length in `[0, C]`. The physical slot of logical index `i` is
`i & (C - 1)`. A thief that claims an entry reads its initialized slot.

**Preservation.** Initially both indices are zero. A push can add one slot
only when the owner's distance check leaves room. A stale top observation
can make that check conservative. Steals can only advance top. A pop
tentatively decrements bottom. If the result is behind top, it restores
bottom and returns empty. If they meet, the one claimant advances top and
the owner restores bottom to match. Otherwise the decrement removes the
newest slot. A batch can extend the live interval only by the bounded number
of entries in §3. The transient empty decrement is one behind, which is
outside the live unsigned-distance range even at rollover. Concurrent
size samples are hints. A thief validates the count and must still win its
claim. [Local ring operations](../src/RunQueue.c#L56)

For a push at `i`, bottom must be above `i` for a successful claim at that
index. The owner writes the slot, issues a release fence, and publishes
`bottom = i + 1`. A thief's acquire load of bottom synchronizes with the
fence if it reads that store or a later same-owner store in its hypothetical
release sequence. Earlier entries surviving the later store retain their
publication ordering. The startup mutex handoff supplies the ordering for
preloaded slots across the change of owner. The checks in §2 account for
a concurrent pop or reuse. [C11 draft N1570 §7.17.4 ¶3](https://www.sigbus.info/n1570#7.17.4)

**Checks.** [Push publication probe](../tests/run_queue_probes.c#L89) pauses
after the slot write and verifies that only the older entry is claimable.
[Ring rollover test](../tests/scheduler_tests.c#L1256) crosses zero with two
live entries, rejects a full push, and still claims both original entries.

## 2. Each local entry has at most one claimant

**Invariant.** Each published entry can be removed once. The same physical
slot and even the same logical bottom index can hold successive entries.

**Preservation.** Successful top CAS operations advance top by one in its
modification order. At most one thief wins a given top, and a last-entry
owner pop must use that same CAS. Consider an owner decrement to `i` and
a thief attempting to claim the same publication at `top == i`. Let
`F_O` and `F_T` be the SC fences in those operations.

| Fence order | Consequence |
| --- | --- |
| `F_O < F_T` | C11 §7.17.3 ¶11 orders the thief's bottom observation at the owner's decrement or a later store. The decrement excludes `i`. If a later store again exposes `i` after the owner removes it as the newest of several entries, it follows a fresh push at `i`. If the owner is restoring bottom after the last-entry attempt, the top CAS decides ownership. |
| `F_T < F_O` | If `i` was established by a top CAS, that CAS happens before `F_T` through the acquire top load. By §7.17.3 ¶9 the owner's post-fence top load sees `i` or a later advance. At equality the owner needs the same CAS. Above it the owner returns empty for this pop. When `i` is the initial top, there is no earlier top to read. |

Before reuse on a later ring lap, the owner's capacity check must acquire
a top advance that released the old position. If a delayed thief wins
that advance, its slot read is sequenced before the CAS. The CAS or a
later RMW in its release sequence then orders the read before the reuse.
Atomic coherence excludes the later overwrite from that read. If a
different claimant advances top first, the delayed thief may read the
reused bits, but its stale CAS fails. The code converts the slot bits to
a pointer only after a successful claim.
[Owner pop and thief claim](../src/RunQueue.c#L75) ·
[C11 draft N1570 §7.17.3](https://www.sigbus.info/n1570#7.17.3) ·
[Lê et al., *Correct and Efficient Work-Stealing for Weak Memory Models*, §5](https://fzn.fr/readings/ppopp13.pdf)

**Checks.** The [slot reuse probe](../tests/run_queue_probes.c#L105)
delays a thief past rollover and reuse after either an owner or another
thief wins. The [last-entry probe](../tests/run_queue_probes.c#L125)
forces the thief to win after the owner begins its last-entry pop. The
[concurrent claim test](../tests/scheduler_tests.c#L1389) checks a per-task
visit count of one while an owner and three thieves recycle a small ring.

## 3. A local batch conserves entries and destination capacity

**Invariant.** If a batch claims `1 + k` source entries, it returns one and
publishes exactly `k` entries in the destination. Those entries are private
to the transfer between the source CAS and destination publication.

**Preservation.** After the first claim, let `n` be the original sampled
count and `f` the sampled destination free slots. The copy loop starts
with zero copies and takes at most `min(f, floor((n - 1) / 2))` additional
entries. The destination owner owns bottom for the transfer, so its peers
can only free further space. Each iteration samples the source again,
checks the expected next top, and attempts the ordinary one-entry CAS.
A failure leaves the copy count unchanged. Each success writes one
private destination slot and increments the copy count. One release fence
and bottom update publishes exactly the copied interval. The worker clears
the queued flag of the first entry only when selecting it for dispatch.
[Batch transfer](../src/RunQueue.c#L136) · [Task selection](../src/Worker.c#L146)

**Checks.** The [shrinking victim probe](../tests/run_queue_probes.c#L144)
forces the owner to pop three newest entries without advancing top and
checks that the thief copies only the remaining oldest one. The
[batch publication probe](../tests/run_queue_probes.c#L168) attempts claims
from both queues before the destination bottom moves. The
[capacity and rollover test](../tests/scheduler_tests.c#L1311) verifies
that a single free destination slot caps the transfer.

## 4. One scheduler path owns each green context

**Invariant.** A task has one dispatch right. Its right can be held by
a publisher, stored in a ready queue, transferred by a batch, or held by a
worker after a claim. A park temporarily holds the next dispatch right
until both arrivals complete.

**Preservation.** Spawn initializes a private task and sets `queued = 1`
before publication. A successful claim grants one worker the right to clear
it. That worker resumes the task. A cooperative yield can set `READY` on
the green stack, but the worker first regains its scheduler stack and then
acquires the next enqueue right with a zero-to-one CAS. Parking can set
`WAITING` while the green stack still runs. §7 defines when its next
right is released. Both wake and yield publish only after winning their
enqueue CAS. A finished task's worker observes `DONE` and retires it.
The queue ordering in §1 and §5 carries initialization and subsequent
context writes to the next claimant. `queued` alone does not make a task
visible or make its context safe to resume.
[Context state and yield](../src/GreenThread.c#L125) ·
[Dispatch and retirement](../src/Worker.c#L216) ·
[Wake enqueue](../src/VM.c#L160)

**Checks.** The [local steal dispatch test](../tests/scheduler_tests.c#L1282)
checks that copied tasks stay marked queued until they are individually
claimed. The [idle snapshot probe](../tests/vm_probes.c#L214) requests the
same ready enqueue twice and checks one queue entry and one flag clear.

## 5. The shared ready ring preserves FIFO order and reserved capacity

**Invariant.** `count <= reserved <= capacity`. The array has a fixed
power-of-two capacity. The `count` live entries beginning at `head` are
in enqueue order, with indices wrapping at capacity. Each entry has one
reservation. Some reservations also cover tasks outside the ring that
may need to enqueue later.

**Preservation.** Initialization starts with zero entries and reservations.
Enqueue writes at the index `(head + count) & (capacity - 1)`. A claim reads
the oldest entry, advances the head modulo capacity, and decrements the
count. The queue mutex serializes both constant-time operations and
carries the publisher's writes to a later claimant.
[Shared queue operations](../src/GlobalRunQueue.c)

Reservations use a separate atomic counter so local admission and
retirement can account for slots independently of the queue mutex.
Compare-and-exchange increments the count only when it is below
capacity. An attempt that observes full capacity returns `EAGAIN`.
Releasing a reservation accounts for exactly one slot. The atomic
operations track capacity, and publication through the ring still uses
the mutex.
[Slot reservation](../src/GlobalRunQueue.c#L50)

Admission reserves one slot before publishing a task into either queue.
The task keeps it across local dispatch, park, and yield, and releases it
on retirement. A rejected local push releases its reservation. A
caller-owned context reserves before parking or registering an event.
That reservation is released on abort or when its ready entry is claimed.
Direct shared enqueues reserve a slot for a single entry. A publisher
holding a reservation always has array space when its task is outside
the shared queue, so wakeup and yield publication take constant time
without allocating.

A shared batch repeats head removal under the lock, returning the first
entry and pushing the extras locally. With initial count `n > 0`, it
takes at most `1 + floor((n - 1) / 2)` entries. Its extra claims are
capped by the destination's free space, which peers can only increase
during the transfer. Worker searches claim one shared task at a time
and take batches from peer deques. FIFO describes claim order. Different
workers or a destination LIFO can change execution order.
[Shared batch transfer](../src/GlobalRunQueue.c#L122) ·
[Worker queue search](../src/Worker.c#L125)

**Checks.** The FIFO test rejects an enqueue at capacity, reuses a freed
slot across wraparound, and checks claim order through a capacity-limited
batch. The admission probe exhausts the fixed reservation budget and
verifies that retiring tasks make room for a retry.
The wake and yield test fills the local deque and checks that both
wakeups and yielded tasks run. The external admission test queues
`MAX_QUEUE_SIZE + 1` tasks while the sole worker is occupied and checks
that every task runs. The park rollback probe checks that an aborted or
rejected registration releases its reservation.
[FIFO test](../tests/scheduler_tests.c#L1206) ·
[Fixed-capacity admission probe](../tests/vm_probes.c#L149) ·
[Wake and yield test](../tests/scheduler_tests.c#L530) ·
[External admission test](../tests/scheduler_tests.c#L727) ·
[Park rollback probe](../tests/vm_probes.c#L171)

## 6. Each registered event has one live waiter identity

**Invariant.** At `eventLock` boundaries, every waiter slot is on the free
list or links one FD and one task back to its slot. An event can detach only
the active slot whose generation it carries. A disabled watch belongs to a
managed FD and has no waiter slot or task reference. `eventWaiterCount`
counts active records, `readableWaiterCount` counts active caller-owned FDs,
and `unmanagedWaiterCount` counts those that need raw-close detection.

**Preservation.** Initialization adds every slot to the free list. Growth
adds initialized free slots and preserves active indices. Registration takes
one free slot, increments its generation, and installs the new token using
ADD or MOD. Failed installs return the slot without changing the links or
counts. On delivery the event loop checks the index, active bit, and
generation under the same lock. Detachment clears the links, returns the
slot, and reduces the counts. A duplicate fails the active check, and a
delivery carried across slot reuse fails the generation check.

A managed FD opts in before its first wait. Epoll disables a one-shot
registration when it delivers an event, and raw-close validation skips
managed FDs. The VM can therefore release the waiter and keep the disabled
registration after a normal event. The next waiter rearms it with MOD and
its new token. Aborting an armed wait removes the registration. Closing
through the VM removes a managed registration before closing the FD, even
when there is no active waiter. An owned timer FD is closed on detachment.
Unmanaged waits use ADD and DEL, and raw-close validation can detect a
missing registration because Linux keys it by FD number and open file
description.
[Registration and detachment](../src/VM.c#L511) ·
[Linux epoll identity](https://man7.org/linux/man-pages/man7/epoll.7.html)

**Checks.** The [capacity and reuse test](../tests/scheduler_tests.c#L272)
fills the table and checks that one completed wait frees a slot for a new
registration. The [stale and duplicate event probe](../tests/vm_probes.c#L107)
replays a captured kernel event after slot reuse, then delivers two copies
of the new event. Only the current registration produces a successful
wake. The managed-watch probe checks rearm with unread data, recovery from a
failed MOD, stale deliveries, and close with a duplicate descriptor still
open. The rollback probe also checks the free list and map after a rejected
epoll ADD.
[Managed-watch probe](../tests/vm_probes.c#L193)

## 7. A park resumes only after context save and event completion

**Invariant.** For each successful park, publication requires both
**S**, the scheduler's arrival after the context is saved, and **E**, the
arrival that records the event result and detaches the waiter. Each arrival
can contribute once. An explicit park with no registrar needs exactly one
caller-provided E.

**Preservation.** The running context initializes `parkHandoff = false`
before registration. The scheduler contributes S once when it returns
from the context switch with `WAITING`. §6 supplies at most one E.
Each arrival exchanges true into the flag with acquire-release ordering.

| Prior arrivals | Incoming arrival | Old flag | Effect |
| --- | --- | --- | --- |
| None | S or E | false | Record the arrival. |
| S | E | true | E owns the next ready publication. |
| E | S | true | S owns the next ready publication. |
| S and E | None | true | The publication right has been assigned once. |

A read-modify-write sees its immediate predecessor in modification order,
so exactly the second arrival sees true. Its acquire exchange imports
the first arrival's writes. The shared queue mutex then carries the saved
context and result to the next claimant. If registration or the context
save fails, the running green stack rolls back under `eventLock`. Rollback
either detaches the still-active registration or follows an E that could
only have been the first arrival. In either case no S happened and no ready
entry was published.
[Green-thread park and rollback](../src/GreenThread.c#L140) ·
[Scheduler arrival](../src/Worker.c#L92) · [Park handoff](../src/VM.c#L170) ·
[C11 draft N1570 §7.17.3 ¶12](https://www.sigbus.info/n1570#7.17.3)

**Checks.** The [event-first test](../tests/scheduler_tests.c#L413) polls
inside the registrar, checks that the queue stays empty, and repeats the
same wait after resuming. The [save-first test](../tests/scheduler_tests.c#L449)
keeps the FD unreadable until after the scheduler returns and checks one
resume. The [rollback probe](../tests/vm_probes.c#L171) invokes the rollback
path both before and after E without a scheduler arrival.

## 8. The active count makes normal shutdown safe

**Invariant.** The active count equals the number of successful admission
reservations still outstanding. A reservation starts before its task becomes
claimable and ends at rejection or retirement. A normal transition to
`VM_STOPPING` requires zero outstanding reservations at its locked
recheck.

**Preservation.** The count starts at zero. Spawn reserves a shared slot,
then adds one to the active count before enqueue. If the slot budget is
full, it returns `EAGAIN` before incrementing the active count. A full local
queue writes no entry, so spawn releases the slot, undoes the increment,
and returns `EAGAIN`. A successful spawn retains its count across queue
transfers, dispatch, yield, and wait. Its worker subtracts once after
`DONE`. A retiring task can still be undergoing destruction when its
reservation ends. The worker is joined before the run returns.

A worker's initial relaxed load is a hint. The transition to normal
shutdown uses a second load under `lifecycleLock`. If external admission
wins the lock first, its increment happens before that load and coherence
requires that increment or a later count. If shutdown wins, the submitter
sees `VM_STOPPING` and gets `ESHUTDOWN`. The unlocked local admission
path runs on a parent whose reservation is outstanding through the spawn.
Consequently local admission cannot create work from zero. Startup
orders preloaded reservations before worker checks. A runtime error is a
separate transition that can leave work pending for teardown.
[Admission](../src/VM.c#L326) · [Idle check and retirement](../src/Worker.c#L168)

**Checks.** The [full local spawn test](../tests/scheduler_tests.c#L682)
fills the owner's ring from a running parent, checks that the rejected
child leaves the count unchanged, and drains to zero. The
[external admission test](../tests/scheduler_tests.c#L727) submits while
the sole worker is occupied and checks that the accepted backlog drains.
The [startup and shutdown probe](../tests/vm_probes.c#L79) attempts a
submission during the join phase and checks the `ESHUTDOWN` branch.

## 9. Startup publishes one outcome and joins all created workers

**Invariant.** No worker dispatches after partial startup failure.
`liveWorkers` tracks the workers started in the current run that have
yet to report exit once the startup gate opens. The next run opens
admission after the join phase.

**Preservation.** `vm_run()` changes `IDLE → STARTING` under
`lifecycleLock` and holds that lock across worker creation. Workers must
acquire it before reading the outcome. The creator sets `liveWorkers`
to the number created and stores either `RUNNING` or `STOPPING` before
releasing the gate. On failure each created worker takes the exit path
without dispatch. Each decrements once under the lock. The caller waits
for zero in a predicate loop, attempts a join for every created thread,
then sets `IDLE`. A second `vm_run()` during the lifecycle returns
`EBUSY`.
[Startup and joins](../src/VM.c#L394) · [Worker entry and exit](../src/Worker.c#L168)

**Check.** The [startup and shutdown probe](../tests/vm_probes.c#L79)
fails the second creation, verifies the one join and zero dispatches,
then retries and checks the preloaded task runs once. It also checks the
successful run's join phase and admission to the following run.

## 10. Local work cannot indefinitely bypass a global entry

**Progress bound.** If a global entry has `k` entries ahead at publication
and a worker keeps completing queue searches, that worker or a peer claims
the entry within `61 × (k + 1)` subsequent searches by that worker.

**Proof.** The countdown starts at 61. Each queue search decrements it and
every 61st search checks the shared FIFO first and resets it. A search that
misses locally on any other turn also checks the shared FIFO before trying
peers. Thus each block of 61 subsequent searches contains a global-first
attempt. While the target remains queued, such an attempt takes the target
or removes one of its predecessors. By §5, later enqueues cannot increase
the number of predecessors. The bound counts searches. A cooperative task
can delay the next search for as long as it runs without yielding, parking,
or returning. [Queue search](../src/Worker.c#L125)

**Checks.** The [busy-local wake test](../tests/scheduler_tests.c#L579)
checks that a real wake is dispatched while another green thread keeps
yielding locally. The [global cadence test](../tests/scheduler_tests.c#L607)
keeps a local entry available and checks that two shared entries are
selected in FIFO order on searches 61 and 122.

## 11. Queue publication and idle notification close the sleep race

**Invariant.** For a publication that notifies idle workers, the worker
either searches after an observed notification, rejects its stale snapshot,
or has a waiter available to receive the notification. The protocol uses a
retry loop because other workers can claim the published task first.

**Preservation.** After an empty scan, a worker snapshots `workGeneration`
under `idleLock`, checks for shutdown, and scans the queues again.
Publishers insert the work before incrementing the generation under the
same lock. The outcomes depend on the order of the snapshot and notification.

| Notification order | Effect |
| --- | --- |
| Before the snapshot | The mutex orders publication before the second scan. That scan can claim work still available from the published queue. |
| After the snapshot, before the final generation check | The mismatch returns the worker to its search loop. |
| After the final check | The notifier finds the poller role set or a condition waiter enrolled under the lock. With condition wait, unlock and entering the wait are atomic with respect to signaling. |

Notifications can coalesce and may wake a different worker that is already
able to search. Local yield needs no peer notification when returning to
its own deque because that worker continues searching. If a thief
republishes extra tasks in a destination deque, it notifies peers who may
have scanned while the tasks were in transit.
[Idle path and batch notification](../src/Worker.c#L125) ·
[Generation check](../src/VM.c#L794) ·
[POSIX condition wait](https://man7.org/linux/man-pages/man3/pthread_cond_wait.3p.html)

**Checks.** The [idle snapshot probe](../tests/vm_probes.c#L214) publishes
after the snapshot, across counter rollover, and checks that the wait
returns without electing a poller. The
[external wake test](../tests/scheduler_tests.c#L783) waits for poller
election and submits work while no timer or readable FD can wake it.

## 12. Only one idle worker owns blocking epoll at a time

**Invariant.** `blockingPoller` assigns at most one blocking epoll waiter.
The condition bookkeeping satisfies
`0 ≤ notifiedWorkers ≤ parkedWorkers` at `idleLock` boundaries.

**Preservation.** All fields start clear. Under `idleLock`, a worker
either takes the poller role or increments the condition waiter count
before waiting. Signaling reserves at most the number of unnotified
waiters. When a waiter returns, including a spurious return, it decrements
the parked count and consumes one outstanding notification if present,
preserving the inequality. The poller drains its eventfd notification
under the lock and retains the role while its batch fits the available
condition waiters and there is no pending work request for the poller.
Otherwise it clears the role and signals peers for remaining work or
pending I/O. A departing condition waiter can relay the poller handoff
if it finds work to dispatch. Shutdown broadcasts to condition waiters
and interrupts the poller. Nonblocking epoll scans can overlap the
blocking poller, with §6 providing delivery uniqueness. A first unmanaged readable
registration interrupts an indefinite poll so it can adopt the raw-FD
validation timeout.
[Notification accounting](../src/VM.c#L25) ·
[Poller election and handoff](../src/VM.c#L873)

**Checks.** The [idle thief test](../tests/scheduler_tests.c#L837) keeps
a parent running and checks that a blocked peer wakes and steals its child
across repeated runs. The [raw close test](../tests/scheduler_tests.c#L937)
closes an FD while the worker owns blocking epoll and checks that validation
resumes the waiter with `EBADF`.

## Running the checks

On Linux, the normal test target runs the scheduler suite and both
deterministic probe binaries.

```sh
timeout 30s make -B test
```

The deque probes compile production operations with pauses controlled by
pthread barriers. The VM probes exercise production branches with a
controlled worker-creation failure, join observations, and replay of actual
epoll tokens. The tests establish the listed observations for their
schedules. The barriers themselves add synchronization, so the C11
ordering arguments supply the justification for production executions
without those barriers. The progress bounds assume continued worker
scheduling, working OS primitives, and eventual arrival of any event a
task needs to finish.
