# Sohan's Work: Transport Layer, Location Registry, Pi Deployment

## Phase 2

- `Transport` interface for inter-node messaging
- `LocalTransport` MVP for single-JVM testing
- `LocationRegistry` tracking actor locations with epoch numbers and status (ACTIVE, MIGRATING, PAUSED)

## Phase 3

### Transport layer: TCP/TLS codec (`transport` package)

| Class | Purpose |
|---|---|
| `AsyncTransport` | Transport that can push inbound messages to a listener instead of being polled. |
| `FramedTransport` | Shared codec: 4-byte length prefix, sender name inside each frame, one ordered inbox per sender, frame counters. |
| `TCPTransport` | Non-blocking TCP. One NIO `Selector` thread serves every inbound connection; outbound connections are pooled per destination. |
| `TlsTransport` | Mutual TLS 1.3. Both sides present a certificate signed by the cluster CA, and both verify the other. One virtual thread per connection. |
| `TlsContexts` | Loads a node's PKCS12 keystore (its own key plus the cluster CA) into an `SSLContext`. |

Design choices:
- **One selector thread for TCP.** The Pi 4 has 4 cores, so a thread per connection does not scale there; one selector does.
- **Virtual threads for TLS.** The blocking TLS API is simpler and less error-prone than `SSLEngine` over NIO, and Java 21 virtual threads make one thread per connection cheap again.
- **Length-prefixed frames.** TCP is a byte stream, so messages can split or merge across reads. The decoder reassembles them and rejects corrupt length prefixes.
- **Bounded inboxes.** A full inbox blocks the reader, which pushes back on a fast sender instead of exhausting the Pi's memory.
- **Fault isolation.** A malformed frame, a bad length prefix, or an untrusted peer drops only that one connection; the node keeps serving everyone else.
- **Mutual TLS with a cluster CA.** A device without a CA-signed key cannot send or receive traffic. Each node has its own key, so one node can be replaced without re-keying the others.
- **Clean shutdown.** `close()` closes the server socket, every outbound connection, and every accepted inbound connection, then waits for the I/O thread, so the port and sockets are really released.

Certificates are generated per deployment with `scripts/gen-cluster-certs.sh` and are never committed:

```bash
scripts/gen-cluster-certs.sh certs <password> pi mac
```

### Location registry

`LocationRegistry` now stores immutable entries and changes them only through atomic operations, so two threads can never interleave a read and a write on the same actor:
- `register(actorId, location, epoch)` records an actor at a known epoch.
- `beginMigration(actorId, expectedLocation)` moves ACTIVE to MIGRATING only if the actor is active at the expected location, so two moves of one actor can never both start.
- `commitMigration(actorId, expectedEpoch, newLocation)` moves the actor and bumps the epoch only if the epoch has not changed, so the epoch works as a fencing token.

### Pi deployment

Raspberry Pi 4 Model B running Raspberry Pi OS Lite (64-bit), with OpenJDK 21, Maven, and Git installed. To build and run the full test suite on the Pi:

```bash
git clone https://github.com/sohanmshetty49/EdgeActors.git
cd EdgeActors
mvn clean test
```

### Testing

- Transport and registry tests: `TCPTransportTest`, `FramedTransportTest`, `TlsTransportTest`, `LocalTransportTest`, `LocationRegistryTest`, `LocationRegistryMigrationTest`.
- TLS tests generate throwaway keystores with `keytool` at test time, so no keys are committed. They cover untrusted servers, untrusted clients, plain TCP clients hitting the TLS port, and bad frames from authenticated members.
- Failure paths covered: frames split across reads, corrupt length prefixes, frames without a sender, peers that disconnect, peer restarts with reconnection, unreachable nodes, and oversized messages.
- Registry tests include a race where eight threads try to start the same migration and exactly one wins.

### Per-actor metrics (FR12)

- `ActorSystem.processedCount()` and `averageProcessingMicros()` report how many messages an actor handled and the mean time spent in `receive`, failed messages included.
- `LocalActorHost.metrics(actor)` reports the same for migratable actors, plus mailbox depth, failures and restarts; `mailboxDepths()` lists every actor's depth.
- Node shell: `metrics <actor>` prints the current node, mailbox depth, processed count, mean processing time, failures and restarts.

### Supervision for migrated actors

Migratable actors used to log a failed message and carry on. `LocalActorHost` now applies the same `Supervision` policies as the `ActorSystem`:
- RESTART replaces the instance and keeps the mailbox; each restart uses the actor's restart budget.
- STOP, ESCALATE, or an exhausted budget stops the actor. The host is the top of the tree for migrated actors, so an escalated failure stops the actor, as the root guardian does in the `ActorSystem`.
- Messages queued behind a fatal failure, and any sent afterwards, are counted as dead letters (`deadLetterCount()`, shown in `stats`), never dropped silently. A snapshot waiting behind the failure fails instead of hanging.
- The policy and a fresh restart budget apply on whichever node currently hosts the actor.

### Automatic migration (FR11)

`AutoMigrator` checks the node's load at a fixed interval. When an actor's mailbox reaches the threshold, or system CPU load reaches its threshold, it migrates the actor with the deepest mailbox to the configured node through the normal handoff protocol. A cooldown (10 s) after every attempt prevents bursts of migrations. Each decision is logged.

```bash
java -cp target/edge-actors-0.1.0.jar com.northeastern.cs5010.migration.NodeMain \
    --name pi --port 9100 --peer mac=<mac-ip>:9100 --auto-migrate mac --auto-depth 100 --auto-cpu 0.8
```

Run the trigger on the edge node only; two nodes triggering toward each other could move actors back and forth.

### Migration pause time

- `BlobActor` holds a chosen amount of state (`fill <bytes>`), and the node shell's `pause <node> <bytes> [runs]` times repeated migrations of a fresh blob actor and prints mean, standard deviation, min and max.
- The frame limit was raised from 1 MiB to 8 MiB, because a 1 MB actor is about 1.4 MB once encoded.
- The frame decoder now grows its buffer by doubling instead of copying everything it has buffered on every read. Before, a 1.4 MB frame arriving in 8 KB reads was copied about 175 times.

### Tests added

| Test class | What it checks |
|---|---|
| `ProcessingMetricsTest`, `ActorMetricsTest` | Processed counts and processing time in both runtimes; mailbox depths; the `metrics` command for local, remote and unknown actors |
| `HostSupervisionTest` | Restart keeps later messages; exhausted budget and STOP stop the actor and count dead letters; ESCALATE stops at the node root; sliding budget window; a waiting snapshot fails instead of hanging; a migrated actor is supervised on its new node |
| `AutoMigratorTest` | No trigger when quiet or empty; deep mailbox moves only the busiest actor with no loss; CPU trigger; cooldown; aborted attempts; running on its own under load; flags and validation |
| `LargeFrameTest`, `PauseTimeTest` | Random frames in random read sizes; 3 MB frames; a 2 MB message over real TCP; a 1 MB actor migrating over TCP; the `pause` command |

### ActorSystem across nodes: `RemoteRouter` (Phase 2 feedback)

Phase 2 feedback: "LocationRegistry and LocalTransport aren't connected to ActorSystem yet." In Phase 3 the registry and transports drove live migration (`MigrationManager`), but an `ActorSystem` still only delivered to actors on its own node. `RemoteRouter` connects them:

- **Registry.** Every actor started by an `ActorSystem` is registered under its name with its node, and removed when it stops. Each change is announced to the other nodes, so every node's `LocationRegistry` knows where the actors on the other nodes live. `ActorSystem.actorFor(name)` returns a reference to an actor wherever it runs.
- **Sending.** `ActorSystem.send()` hands a message for an actor on another node to the router, which finds the node in the registry and sends it over the transport. The receiving node delivers it to the actor with that name. The sender is a reference to the remote actor, so a reply goes back the same way.
- **Both transports.** Works over `LocalTransport` (in memory, one JVM) and over `TCPTransport` / `TlsTransport`.
- **Any start order.** A starting router sends HELLO and the other nodes answer with the actors they run, so a node that joins late still learns where everything is.
- **No silent losses.** A message for an unknown node, an unreachable node, a configured `LocalTransport` node that does not exist, or an actor that does not run on the receiving node is counted as a dead letter, and the router counts the failed send.
- **Text only.** Payloads between nodes are text, carried exactly with every field Base64 encoded. Java serialization and JSON are not used; the `ActorRef` and `Message` Javadoc now say so.
- **Order.** Messages from one sender to one actor stay in order: one ordered stream per pair of nodes, and a FIFO mailbox at the receiver.
- `ActorSystem` itself only gained a small `Remote` interface, so the `actors` package still does not depend on `transport`. Local sends work exactly as before, and without a router a message for another node is a dead letter, as it was.

Tests (`RemoteRouterTest`, 14): 1,000 ping-pong round trips between two `ActorSystem`s over `LocalTransport` and over TCP, all replies once and in order; the registry follows actors starting and stopping on both nodes; a node that starts later still learns existing actors; local delivery never touches the network; unknown nodes, unreachable nodes, missing peers and missing actors become dead letters; non-text payloads are refused; any text (separators, newlines, Unicode, empty) is carried exactly; malformed frames are ignored; closing detaches the router.

### Pi evaluation

Run on December 6, 2026 at commit 3120c96, on the Raspberry Pi 4 (edge, Raspberry Pi OS Lite 64 bit, 4 cores, Java 21.0.13.1) and a MacBook Air (cloud node) on the same home Wi-Fi.

**1. Full test suite on the Pi**

```bash
cd ~/EdgeActors && git pull && mvn clean test
```

| Machine | Tests | Result |
|---|---:|---|
| Raspberry Pi 4 | 256 | Tests run: 256, Failures: 0, Errors: 0, Skipped: 0; BUILD SUCCESS in 1 min 41 s |

**2. Benchmarks on the Pi** (same command on the laptop for comparison)

```bash
mvn -q compile
java -cp target/classes com.northeastern.cs5010.bench.BenchmarkMain --faults --net-faults 50 2>/dev/null | tee bench-pi.txt
```

| Machine | threads+locks (ops/s) | channels (ops/s) | actors (ops/s) | actors read p99 (us) | Network fault runs: invariants held? |
|---|---:|---:|---:|---:|---|
| Raspberry Pi 4 | 9,127,158 | 678,486 | 547,584 | 298.1 | Yes: 150 runs (50 per fault mix), 45,000 messages, 0 lost, 0 duplicated, 0 out of order, never two live copies |

All three models gave the correct totals. Crash injection on the Pi (4 workers, 100,000 jobs per row): 0 lost and 0 duplicates at every crash rate; with a budget of 3 restarts per 60 s all 4 workers stopped and the remaining 99,730 jobs were reported as dead letters. The Mac was not part of this benchmark run; the load sweep on both machines is in `SHRAAVYA_WORK.md`.

**3. Migration pause time, Pi to laptop** (both nodes running `NodeMain`, at the `pi>` prompt)

```
pause mac 1024 10
pause mac 102400 10
pause mac 1048576 10
```

| State size | Mean (ms) | Std dev (ms) | Min (ms) | Max (ms) | Committed |
|---:|---:|---:|---:|---:|---|
| 1 KB | 46.11 | 64.85 | 14.52 | 162.08 | 5 of 5 |
| 100 KB | 55.42 | 33.93 | 33.20 | 114.63 | 5 of 5 |
| 1 MB | 165.69 | 24.49 | 138.79 | 203.18 | 5 of 5 |

Over Wi-Fi a 1 MB actor pauses about 166 ms on average. The large spread at 1 KB comes from one slow run (162 ms) among faster ones.

**4. Live migration and auto-migration demo**

Manual: `spawn c`, `send c 1000`, `migrate c mac`, `send c 1000`, then `status c` on the laptop should show `count=2000 ... outOfOrder=0`.

Automatic: start the Pi node with `--auto-migrate mac --auto-cpu 0.8`, `spawn c`, then load the Pi's CPU from a second SSH session with `for i in 1 2 3 4; do yes > /dev/null & done`. Within a second the Pi logs `auto-migrating c to mac: CPU load ...`. Stop the load with `kill %1 %2 %3 %4`.

| Demo | Result |
|---|---|
| Manual migration, Pi to Mac | `send c 1000`, `migrate c mac` (COMMITTED in 57 ms), `send c 1000`; on the Mac: `location=mac epoch=1 status=ACTIVE count=2000 sum=2001000 outOfOrder=0` |
| Automatic migration on CPU load (`--auto-cpu 0.8`) | With all 4 Pi cores loaded, the Pi logged `auto-migrating c to mac: CPU load 100% reached 80%` and `COMMITTED in 112 ms` with no command typed; 2,000 messages sent afterwards reached the actor on the Mac in order (`count=2000 outOfOrder=0`) |
| Automatic migration on mailbox depth (`--auto-depth 20`, CPU check off) | `send c 1000` kept the actor on the Pi; during `send c 200000` the Pi logged `auto-migrating c to mac: mailbox depth 366 reached 20` and `COMMITTED in 1828 ms`; on the Mac: `count=201000 sum=20200600500 outOfOrder=0`, so messages sent before, during and after the move all arrived once and in order |

## Phase 5

### Reconnect with backoff (Phase 1 SRS)

Phase 1 planned that a node retries a lost connection with backoff instead of trying again on every send. Before this change, every send to an unreachable node opened a new connection attempt, so a sender in a loop kept hammering a node that was down.

`ReconnectBackoff` keeps a failure count per destination. After a failed connection attempt, the next attempt to that destination is allowed only after a delay of 100 ms, doubling with each further failure (100, 200, 400, 800, 1600 ms) up to a cap of 2 s. A send inside the waiting time fails at once with `BackingOffException` (an `IOException`), so callers handle it the same way as any other unreachable node. A successful connection resets the count. Each destination has its own count, so one node being down does not slow sends to the others.

`TCPTransport` and `TlsTransport` both use it in `connectionTo()`: TCP counts a failed `connect`, and TLS counts a failed connect or a failed handshake. Nothing else changes: the ordered outbox in `MigrationManager` already retries forwards every 100 ms, and those retries now go through the same backoff.

Tests (`ReconnectBackoffTest`, 7): the delay schedule and the cap; a new destination is allowed at once; a failure makes the next attempt wait; each further failure doubles the wait; a success resets it; destinations are independent; and over real TCP, a send to a port with no listener fails, the next send is refused by the backoff, and once a receiver starts on that port the sender gets through and the message arrives. All 263 tests pass.

### Migration over mutual TLS on real hardware

Run on December 11, 2026, Raspberry Pi 4 (Java 21.0.13.1, 4 cores) to MacBook Air (Java 21.0.2, 10 cores) on the same home Wi-Fi, both nodes started with `--tls` and their own keystore from `scripts/gen-cluster-certs.sh` (the password is read from `EDGE_TLS_PASSWORD`, not typed on the command line). The code was the Phase 4 commit plus the reconnect backoff above.

```bash
scripts/gen-cluster-certs.sh certs "$EDGE_TLS_PASSWORD" pi mac      # on the Mac; certs/pi.p12 copied to the Pi
# Pi:  NodeMain --name pi  --port 9100 --peer mac=<mac ip>:9100 --tls certs/pi.p12
# Mac: NodeMain --name mac --port 9100 --peer pi=<pi ip>:9100  --tls certs/mac.p12
```

Both nodes printed `listening on port 9100 with mutual TLS`. At the `pi>` prompt: `spawn c`, `send c 1000`, `migrate c mac`, `send c 1000`, `pause mac 1048576 5`; then `status c` on the Mac.

| Step | Result |
|---|---|
| `migrate c mac` | COMMITTED in 766 ms |
| `status c` on the Mac | `location=mac epoch=1 status=ACTIVE count=2000 sum=2001000 outOfOrder=0`: all 2,000 messages, each once (the sum of 1 to 2000 is 2,001,000) and in order |
| `pause mac 1048576 5` (1 MB of state) | mean 147.99 ms, std dev 20.63 ms, min 134.37 ms, max 184.10 ms, 5 of 5 committed |

The 1 MB pause over mutual TLS is in the same range as over plain TCP in the Phase 4 run (mean 165.69 ms, std dev 24.49 ms), both over Wi-Fi.

