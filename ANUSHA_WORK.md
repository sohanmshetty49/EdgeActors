# Anusha's Work: Actor Core, Supervision Tree, Handoff Protocol

## Phase 2

### Actor Core Foundation
- Actor base class with receive() lifecycle
- ActorRef: immutable actor reference with UUID
- ActorSystem: manages actor lifecycle and routing
- ActorRunner: polls mailbox and dispatches messages
- Mailbox: BlockingQueue-based async message delivery
- Message: envelope with sender, recipient, payload, timestamp

## Phase 3

### Supervision tree (`actors` package)

| Class | Purpose |
|---|---|
| `Supervision` | A child's policy: RESTART (with a restart budget), STOP, or ESCALATE. |
| `RestartBudget` | Sliding window: at most N restarts within any window of length W. |
| `EscalatedFailure` | The failure a parent receives when a child escalates; names the child, keeps its error as the cause. |
| `ActorCell` | Per-actor record: current instance, mailbox, parent, children, budget, counters. |
| `ActorSystem` | Spawns top-level actors and children, applies supervision, stops subtrees, tracks dead letters. |
| `ActorRunner` | Runs one actor's message loop and reports failures to the system. |
| `Actor` | Adds `preStart()` and `postStop()` lifecycle hooks and access to the system for spawning children. |

**Directives**

| Directive | What happens when the actor's `receive` throws |
|---|---|
| RESTART | The instance is replaced by a fresh one (`postStop` on the old, `preStart` on the new). The mailbox and ref are kept, so only the failing message is lost and everything queued behind it is still processed. Restarting an actor restarts its whole subtree. |
| STOP | The actor and its whole subtree stop. Mail sent afterwards is counted as dead letters. |
| ESCALATE | The parent fails with an `EscalatedFailure`, and the parent's own policy decides. This cascades upward. A failure that reaches the top is handled by the root guardian, which stops that top-level actor. |

**Restart budget and cascade.** A RESTART policy carries a budget such as "3 restarts per minute". When a failure would exceed it, the actor is not restarted again; the failure escalates instead. A crash loop therefore climbs the tree until some supervisor either absorbs it with its own budget or the root guardian stops it. A fresh instance that fails in `preStart` counts against the same budget, so even a broken constructor-time setup terminates.

**API**

```java
ActorRef parent = system.actorOf(Worker.class, "parent", Supervision.restart(5, Duration.ofMinutes(1)));
ActorRef child  = system.spawnChild(parent, Worker.class, "child", Supervision.escalate());
system.stop(parent);                // stops the whole subtree
system.restartCount(child); system.failureCount(child); system.lastFailure(parent);
system.children(parent); system.isAlive(child); system.deadLetterCount(); system.rootStopCount();
```

**Fix to the Phase 2 core.** `ActorSystem` used a fixed pool of 10 threads, and each actor's runner holds its thread for the actor's whole life, so an 11th actor would never run. Actors now run on Java 21 virtual threads, one per actor. A test starts 50 actors and checks they all process messages.

### Live migration handoff protocol (`migration` package)

| Class | Purpose |
|---|---|
| `MigrationManager` | The handoff protocol, one per node. |
| `HandoffMessage` | Protocol messages and their versioned binary codec. |
| `ActorHost` | What the protocol needs from the runtime that runs actors. |
| `LocalActorHost` | Runs migratable actors, one virtual-thread mailbox per actor. |
| `MigratableActor` | An actor whose state can be captured and rebuilt (`snapshot` / `restore`). |
| `CounterActor` | Example actor whose state proves the invariants (count, sum, out-of-order count). |
| `NodeMain`, `NodeConfig`, `NodeShell` | Command-line node that drives migrations between two machines. |

The protocol runs over the transport layer's `AsyncTransport`, so it works unchanged over plain TCP and mutual TLS.

```
source                                  destination
  freeze: ACTIVE -> MIGRATING
  (new messages are buffered)
  wait until actor idle, snapshot
  PREPARE(epoch, state)        ----->   check it can host the actor,
                                        hold the state under a lease
                               <-----   PREPARED | REJECT
  COMMIT(epoch, buffered msgs) ----->   install actor, deliver the batch in order,
                                        register at epoch + 1
                               <-----   COMMITTED | REJECT
  registry -> destination, epoch + 1
  stop local copy, forward anything
  that arrived meanwhile
```

Every request carries a `requestId` and every reply echoes it, so a late reply to an earlier attempt is never mistaken for the answer to the current one.

**Abort and recovery**

| Failure | Outcome |
|---|---|
| Destination rejects PREPARE (no factory, already hosts the actor, another handoff in progress) | ABORTED; the actor keeps running at the source with every buffered message |
| PREPARE or PREPARED lost, destination unreachable | ABORTED after the reply timeout; ABORT tells the destination to drop held state |
| Actor busy past the freeze timeout, or snapshot fails | ABORTED before the destination is contacted |
| COMMIT arrives after the destination's lease expired, or install fails | REJECT; the source restores the actor locally |
| No reply to COMMIT after all retries | IN_DOUBT: the actor is paused and its messages held. `resolve` sends QUERY; the destination answers COMMITTED (the source finishes the move) or REJECT (the destination discards held state so a late COMMIT can never apply, and the source restores the actor) |

### Reliable, ordered forwarding (fix found by network fault injection)

Shraavya's network fault injection (`MigrationFaultHarness`) found two bugs in the handoff protocol:
1. **Loss during a partition.** When the old node could not forward a message because the link was down, the message was dropped and only logged. The sender never knew.
2. **Reordering when an actor moves back toward its sender.** Messages sent before the move travel through the old node and could arrive after newer messages delivered directly.

Fixes in `MigrationManager`:
- **Ordered outbox per peer.** A forwarded message that cannot be sent is kept and retried in order every 100 ms until it goes through. A new message never overtakes a waiting one. A client's own send still fails with an IOException while the link is down. Protocol requests and replies are dropped instead of queued while forwards are waiting; the protocol already recovers from that through its timeouts.
- **Drain fence.** After COMMITTED the old node forwards what it still buffered, then sends a new `DRAINED` message. Until it arrives, the new node holds messages from its own clients and releases them in order afterwards. If DRAINED never arrives, they are released after `drainTimeout` (10 s by default). An actor still draining is not migrated again until the drain finishes.

Before and after, over randomized runs with delays, lost replies and partitions:

| | Lost | Out of order | Two live copies | Duplicates |
|---|---:|---:|---:|---:|
| Before the fix (30 runs with partitions) | 121 | 0 | 0 | 0 |
| Before the fix (30 runs, actor moves back, no faults) | 0 | 5 | 0 | 0 |
| After the fix (every scenario) | 0 | 0 | 0 | 0 |

Tests: `ReliableForwardingTest` (forwards across a down link are retried in order instead of lost; a client's send still fails visibly; protocol messages do not overtake waiting forwards; an actor moving back gets its sender's messages in order; held messages are released if DRAINED never arrives), with `FlakyLink`, a test transport that fails chosen sends.

### Any number of actors at once (Phase 2 feedback)

Phase 2 feedback: "ActorSystem uses a fixed pool of 10 threads and each runner blocks on take(), so an 11th actor would never run."

- **The pool.** Since Phase 3 every actor runs on its own virtual thread (`Executors.newVirtualThreadPerTaskExecutor()`), with no upper limit. A runner still waits in the mailbox's blocking `take()`, but on a virtual thread that parks only the virtual thread and gives its OS carrier thread back, so an idle actor holds no pool thread.
- **A second limit found while testing this.** Writing the test for the feedback showed that actors blocked *inside* `receive` (a sleep, I/O, waiting on something) could still only run as many at once as there are CPU cores: 2 on the test machine, 4 on the Pi. `ActorCell` used `synchronized`, and on Java 21 a virtual thread that blocks inside a `synchronized` block stays pinned to its carrier. With actors waiting on each other this could even deadlock. `ActorCell` and `ActorSystem` now use a `ReentrantLock` per actor instead, which a blocked virtual thread releases. The locking rules are unchanged: one actor's lock at a time, never two.
- **Tests** (`ManyActorsTest`):
  - the reviewer's case: 10 actors blocked inside receive, and an 11th actor still runs at once;
  - 2,000 actors blocked inside receive at the same time all get there (before the lock change only 2 of 2,000 did), then all finish;
  - a new actor runs at once while 500 idle actors wait in `take()`.
- **One more always-true check removed.** `MigrationManagerTest` asserted `durationMillis() >= 0`; it now checks the reported pause is no longer than the measured time of the call.

## Correctness argument

### Handoff invariants

**I1, no loss.** A message sent to a migrating actor goes to exactly one of three places: the old instance (before the freeze), the buffer (after the freeze), or forwarding (after the move). The freeze and the "is it migrating?" check happen under the same per-actor lock as delivery, so no message can slip between them. Everything in the buffer when COMMIT is sent travels inside COMMIT; anything that arrives later is forwarded after COMMITTED, under the same lock, before any newer message can be routed. On every abort path the buffer is replayed locally, oldest first. A forward that cannot be sent because the link is down is kept in an ordered outbox and retried until it goes through, so a network partition delays forwarded messages instead of losing them. A client's own send that cannot reach the actor fails with an IOException, so the client knows it was not accepted. A message is therefore dropped only if a node holds no route newer than the one the message already used, which is logged and counted.

**Order.** Messages from one sender keep their order across a move. Forwards to a peer leave through one ordered outbox, and protocol messages never overtake waiting forwards. When an actor arrives, the new node holds messages from its own clients until the old node sends DRAINED, which follows everything the old node still had to forward. So a message sent before the move, which travels through the old node, is never overtaken by a later one delivered directly. If DRAINED never arrives, the held messages are released after the drain timeout.

**I2, no duplication.** The only message that carries actor messages between nodes in a batch is COMMIT, and it can be retried. The destination applies COMMIT only when it holds prepared state for exactly that epoch, and applying it moves the destination's epoch past it. A retried COMMIT for an epoch the destination has already passed is acknowledged but not applied. After IN_DOUBT resolves as committed, the source drops its copy of the batch instead of forwarding it again.

**I3, single live location.** The destination does not create the actor until COMMIT, and the source stops its copy only after COMMITTED. Between those two moments the source copy is frozen (no messages are delivered to it), so at most one copy ever processes messages. If COMMITTED never arrives the source cannot know which side holds the live copy, so it parks its copy as PAUSED instead of resuming it. QUERY settles the question: a REJECT answer also deletes the destination's prepared state, so a COMMIT still in flight can no longer create a second copy. Epochs only grow, and a migration commits only from the epoch it started at, so two migrations of the same actor cannot interleave.

**Forwarding terminates.** A node forwards a message only if it knows an epoch strictly greater than the one the message carries. Epochs are bounded by the number of moves made so far, so a message cannot circulate forever, even when nodes hold stale routes.

### Supervision properties

**No deadlock.** An actor's lock is held only while it runs `receive`, `preStart`, or while its instance is swapped. Supervision decisions run after the failing `receive` has returned, and restarting a subtree locks one actor at a time. `postStop` runs on the stopping actor's own thread. No code path holds two actors' locks at once, so escalations from many children at the same time cannot deadlock (tested with 20 simultaneous escalations).

**Crash loops terminate.** Each RESTART consumes budget, and an exhausted budget turns into ESCALATE. Each escalation moves one level up the finite tree, and the root guardian always stops. So any sequence of repeated failures ends in finitely many steps.

**The tree stays consistent.** A child is attached to its parent while holding the parent's lock and only if the parent has not stopped, so stopping a parent cannot miss a child created at the same moment. Stopping cascades to the whole subtree, and restarting a parent restarts its whole subtree, so no child keeps state tied to a parent instance that no longer exists.

**Lifecycle hooks pair up.** `postStop` runs exactly once for each instance whose `preStart` ran. An actor stopped before its thread ever started runs neither.

## Testing

- `SupervisionTest`: 18 tests covering restart with fresh state and kept mailbox, the sliding restart budget (using a fake clock), failing `preStart`, STOP with dead letters, explicit subtree stop, budget exhaustion escalating to a parent that restarts the subtree, escalation to a stopping parent, multi-level cascades, the root guardian, 20 simultaneous escalations without deadlock, 50 concurrent actors, actors spawning their own children, failing lifecycle hooks, and policy validation.
- Migration: 64 tests. Fault injection through `FaultyTransport` drops chosen protocol messages (PREPARED, COMMIT, COMMITTED, QUERY) to drive every abort and recovery path over real sockets. Every migration test checks the invariants with numbered messages: count equals n (no loss), sum equals n(n+1)/2 (no duplication), zero out of order. One test migrates an actor while 3,000 messages keep arriving.
- Coverage (JaCoCo): supervision classes 95% instructions and 88% branches; `migration` package 98% instructions and 97% branches.

### Rare reordering after a move back (found in Phase 4 testing)

Phase 4 ran 200 randomized migrations per fault mix, as Phase 1 asked, instead of 50. That found a rare bug: about 1 in 100,000 messages arrived out of order (5 of 540,000 in 1,800 runs). Nothing was lost or duplicated, and there were never two live copies.

**Cause.** `send()` decided where the actor lives while holding the actor's lock, then released the lock and only then handed the message to the network. If the actor moved back to this node in that gap, the message still went to the old node, which bounced it back after its DRAINED. By then the newer messages held by the fence had already been delivered, so the older one arrived last. `onForward()` had the same gap.

**Fix.** Both methods now hand the message to the peer's ordered outbox while still holding the actor's lock, the same way `finishCommit` already forwards its buffer. A message routed to the old node is therefore always queued before the COMMITTED reply of a move back, so the old node buffers it and forwards it before DRAINED. The lock order (actor lock, then outbox lock) is the same as in `finishCommit`, so no new deadlock is possible.

| 600 randomized runs per set (delay; lost protocol messages; partitions) | Lost | Duplicates | Out of order | Two live copies |
|---|---:|---:|---:|---:|
| Before the fix, 3 sets | 0 | 0 | 5 | 0 |
| After the fix, 2 sets (different seeds) | 0 | 0 | 0 | 0 |

The gap is only a few instructions wide, so no unit test can force it without a test hook in the protocol; the randomized runs above are the check. All 256 tests pass.

## Phase 5

### Per-sender sequence numbers: planned in Phase 1, not added

Phase 1 planned that every message would carry a sequence number per sender, checked at the destination to drop duplicates and detect gaps. We did not add them, and this is a scope change, not a missing fix:

- **Duplicates are already prevented by the protocol.** The I2 argument above shows that each message is delivered from exactly one place: the old instance, the buffer carried once inside COMMIT (a retried COMMIT for an epoch already passed is acknowledged but not applied), or the ordered outbox after the move.
- **Order is already kept.** Each pair of nodes uses one ordered stream, the mailbox is FIFO, and the DRAINED fence holds newer messages until the old node has forwarded everything (see "Order" above).
- **The measurements agree.** Every migration test checks count, sum and order of numbered messages. The randomized fault runs had 0 duplicates in 540,000 messages before the D-08 fix and 0 duplicates and 0 out of order in 360,000 messages after it.

What sequence numbers would add is a second check at the destination that does not depend on this argument, for example if a future change to forwarding broke it. The tests above would catch such a change in the cases they run; sequence numbers would also catch it in production. Adding them means a counter per sender on every node and a last seen number per sender and actor at the destination, carried across a migration in the snapshot. This is listed under "Scope and Design Changes" in the README.
