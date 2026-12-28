# EdgeActors

[![CI](https://github.com/sohanmshetty49/EdgeActors/actions/workflows/ci.yml/badge.svg)](https://github.com/sohanmshetty49/EdgeActors/actions/workflows/ci.yml)

EdgeActors is a Java 21 actor framework that can move a running actor between a Raspberry Pi edge node and a cloud node without losing or duplicating messages. Each actor has private state and a mailbox and is reached only through messages. Actors are arranged in supervision trees that restart, stop, or escalate on failure, and a two phase handoff protocol over TCP or mutual TLS moves an actor's state and pending messages to another node while senders keep using the same address. The project also compares the actor model with threads and locks and with channel based concurrency on the same workload.

## Team

| Member | GitHub Username | Role |
|---|---|---|
| Sohan Mahesh | @sohanmshetty49 | Transport layer (TCP/TLS codec), location registry, Raspberry Pi deployment |
| Anusha Ravi Kumar | @anusha24-bit | Actor core, supervision tree, migration handoff protocol, correctness argument |
| Shraavya Kishan Bharadwaj | @shraavya-BK | Threads with locks and channel baselines, workload generator, failure injection harness, benchmarks |

Detailed write ups per member: `SOHAN_WORK.md`, `ANUSHA_WORK.md`, `SHRAAVYA_WORK.md`.

## Repository Structure

The packages follow the components in the Phase 1 SRS (Section 8.1).

```
EdgeActors/
  src/main/java/com/northeastern/cs5010/
    actors/       Actor runtime and supervision: ActorSystem, Actor, ActorRef, Message, Mailbox,
                  ActorRunner, ActorCell, Supervision, RestartBudget, EscalatedFailure
    transport/    Transport and registry: Transport, AsyncTransport, LocalTransport,
                  FramedTransport (frame codec), TCPTransport, TlsTransport, TlsContexts, LocationRegistry,
                  ReconnectBackoff (waits longer after each failed connection),
                  RemoteRouter (connects ActorSystems on different nodes)
    migration/    Migration manager: MigrationManager (handoff protocol), HandoffMessage, ActorHost,
                  LocalActorHost (supervised host), MigratableActor, CounterActor, BlobActor,
                  AutoMigrator (automatic migration), NodeMain, NodeShell, NodeConfig
    baselines/    Same workload in three models: CounterService, LockedCounterService,
                  ChannelCounterService, ActorCounterService
    bench/        Workload generator and harnesses: WorkloadSpec, WorkloadGenerator, BenchmarkRunner,
                  LatencyRecorder, FaultPlan, FaultInjectionHarness (actor crashes), ChaosTransport,
                  MigrationFaultHarness, SequenceRecorder (network faults), BenchmarkReport, BenchmarkMain
    examples/     EchoActor, PingPongDemo (two node message demo)
  src/test/java/com/northeastern/cs5010/
    actors/  transport/  migration/  baselines/  bench/  examples/
  scripts/gen-cluster-certs.sh    creates the cluster CA and one TLS keystore per node
  scripts/plot_benchmarks.py      plots load sweep CSVs (throughput and read p99 against clients)
  docs/plots/                     load sweep charts and raw CSVs from the Raspberry Pi and a MacBook Air
  .github/workflows/ci.yml        builds and tests every push on Java 21
  SOHAN_WORK.md  ANUSHA_WORK.md  SHRAAVYA_WORK.md
  pom.xml
```

## Setup and Run

**Prerequisites:** Java 21 and Maven 3.8+. The edge node is a Raspberry Pi 4 running Raspberry Pi OS Lite (64 bit) with OpenJDK 21, Maven and Git.

```bash
# 1. Clone
git clone https://github.com/sohanmshetty49/EdgeActors.git
cd EdgeActors

# 2. Build and run all tests
mvn clean test

# 3. Coverage report
# open target/site/jacoco/index.html

# 4. Build the jar used by the commands below
mvn -q package -DskipTests
```

### Writing an actor

An actor extends `Actor` and handles one message at a time in `receive`. This complete program starts a system, creates an actor, and sends it two messages:

```java
import com.northeastern.cs5010.actors.*;

public class Hello {
    public static class Greeter extends Actor {
        @Override
        public void receive(Message message) {
            System.out.println("got " + message.getPayload());
        }
    }

    public static void main(String[] args) throws Exception {
        ActorSystem system = new ActorSystem("local");
        ActorRef greeter = system.actorOf(Greeter.class, "greeter");
        system.send(greeter, new Message(greeter, greeter, "hello"));
        system.send(greeter, new Message(greeter, greeter, "world"));
        Thread.sleep(200);
        system.shutdown();
    }
}
```

```bash
mvn -q compile
javac -cp target/classes -d /tmp/hello Hello.java && java -cp target/classes:/tmp/hello Hello
# got hello
# got world
```

### Messages between two ActorSystems

```bash
mvn -q compile
java -cp target/classes com.northeastern.cs5010.examples.PingPongDemo                 # in-memory transport
java -cp target/classes com.northeastern.cs5010.examples.PingPongDemo --tcp --count 10  # real TCP sockets
```

Two `ActorSystem`s, `edge` and `cloud`, run in one process, each with its own `LocationRegistry`, transport, and `RemoteRouter`. The edge node finds the `pong` actor on the cloud node through its registry, sends it numbered pings, and the replies come back to the edge node. Every hop is printed, and a summary checks that every reply arrived exactly once and in order:

```
Two nodes: edge and cloud over LocalTransport (in memory)
Registry on edge: pong runs on cloud
  edge/ping  sends ping-1 to cloud/pong
  cloud/pong  received ping-1 from edge/ping, replying pong-1
  edge/ping  received pong-1 from cloud/pong
  ...
Summary: 5 pings sent, 5 pongs received, in order: yes
  edge router sent 5, cloud router received 5; cloud router sent 5, edge router received 5
  dead letters: 0, time: 128 ms
```

### Live migration between two nodes (primary use case UC1)

Start one node on each machine. Replace the example addresses with the real ones.

```bash
# On the Raspberry Pi (other node at 192.168.1.20)
java -cp target/edge-actors-0.1.0.jar com.northeastern.cs5010.migration.NodeMain \
    --name pi --port 9100 --peer mac=192.168.1.20:9100

# On the laptop or cloud node (Pi at 192.168.1.50)
java -cp target/edge-actors-0.1.0.jar com.northeastern.cs5010.migration.NodeMain \
    --name mac --port 9100 --peer pi=192.168.1.50:9100
```

Commands at the `pi>` prompt:

```
spawn c            start counter actor "c" on this node
send c 100         send it 100 numbered messages
migrate c mac      move it to the other node while it runs (prints the outcome and time in ms)
status c           location, epoch, state, and the counter value
metrics c          current node, mailbox depth, processed, mean processing time, failures, restarts
pause mac 1048576  time migrations of an actor with 1 MB of state (mean and spread over runs)
stats              transport and migration counters, memory, cores, dead letters
quit
```

To run the same nodes over mutual TLS, create keystores once and add `--tls` to each node:

```bash
scripts/gen-cluster-certs.sh certs <password> pi mac
# copy certs/pi.p12 to the Pi only; keep certs/mac.p12 on the other node
java -cp target/edge-actors-0.1.0.jar com.northeastern.cs5010.migration.NodeMain \
    --name pi --port 9100 --peer mac=192.168.1.20:9100 --tls certs/pi.p12 --password <password>
```

The `certs/` folder contains private keys and is never committed.

To let the Pi offload actors on its own when it is overloaded (FR11), add to the Pi's command:

```bash
    --auto-migrate mac --auto-depth 100 --auto-cpu 0.8
```

It migrates the busiest actor when a mailbox reaches 100 messages or CPU load reaches 80%, at most once every 10 seconds.

A fixed mailbox number means different things on different hardware, so two smarter triggers can replace or join it:

```bash
    --auto-migrate mac --auto-adaptive --ml-predictions <predictions channel id> --ml-risk 70
```

- `--auto-adaptive` learns this node's normal backlog (seconds of queued work at the speed it has actually been processing) and migrates when a queue keeps growing for 2 seconds and holds more than twice that normal and more than normal plus three standard deviations (at least 0.5 s). Without `--auto-depth`, the fixed depth is switched off.
- `--ml-predictions` reads the overload risk that the MATLAB model in ThingSpeak writes to field 1 of a predictions channel, every 15 seconds, and migrates the busiest actor when a new prediction reaches `--ml-risk` percent. Each prediction is used at most once. Put the channel's read key in `THINGSPEAK_READ_KEY` if the channel is private.

Every automatic migration is logged with the trigger that caused it.

### Live telemetry with ThingSpeak

A node can send its readings to a [ThingSpeak](https://thingspeak.mathworks.com) channel every 15 seconds, so the Pi's health and its actors' activity can be watched live and analysed in MATLAB. Create a channel with these eight fields, then put its write key in an environment variable (it is never passed on the command line or committed):

| Field | Reading |
|---|---|
| 1 | CPU temperature (°C) |
| 2 | Peak CPU load since the last upload (%) |
| 3 | Memory used (%) |
| 4 | Temperature health code: 0 OK (below 60 °C), 1 warm (60 to 80 °C), 2 hot (80 °C and above) |
| 5 | Peak mailbox depth since the last upload |
| 6 | Actors hosted on this node |
| 7 | Migrations committed |
| 8 | Messages processed per second |

```bash
export THINGSPEAK_WRITE_KEY=<channel write key>
java -cp target/edge-actors-0.1.0.jar com.northeastern.cs5010.migration.NodeMain \
    --name pi --port 9100 --peer mac=192.168.1.20:9100 --auto-migrate mac --auto-depth 500 --thingspeak
```

The node checks CPU load and mailbox depth every 250 ms and uploads the highest values, so a queue that fills and migrates between two uploads still shows up. Add `--thingspeak-every 30` to upload less often; 15 seconds is the free plan's minimum. Readings a machine cannot report, such as the CPU temperature on a Mac, are left out of the upload.

### Live dashboard

`dashboard/` is a live "mission control" page for the Pi, served by Streamlit. It reads the ThingSpeak channels straight from the browser every 15 seconds and shows an animated edge to cloud topology (actors orbiting the Pi, packets on the link, a migrating actor flying to the cloud), gauges for CPU load, temperature and memory, one time panel per measure with every migration marked and a shared hover, the ML analysis results, an event feed and the raw readings.

```bash
python3 -m pip install -r dashboard/requirements.txt
cd dashboard && python3 -m streamlit run app.py
```

Set the channel IDs in the sidebar. Read keys are only needed for private channels; put them in `dashboard/.streamlit/secrets.toml` (ignored by git) as `THINGSPEAK_READ_KEY_PI` and `THINGSPEAK_READ_KEY_PREDICTIONS`, and the predictions channel ID as `THINGSPEAK_PREDICTIONS_CHANNEL`. "Preview with simulated data" shows the page without the Pi, clearly labelled as simulated.

### Benchmarks and failure injection

```bash
mvn -q compile
java -cp target/classes com.northeastern.cs5010.bench.BenchmarkMain --faults --net-faults 50 2>/dev/null
```

This runs the same workload on threads with locks, channels, and actors, prints throughput and read latency (p50, p95, p99), and checks that no update was lost. `--faults` adds actor crash injection under supervision, and `--net-faults N` runs N randomized live migrations per row under message delay, lost protocol messages, and network partitions, checking all three invariants on every run. All options are in `SHRAAVYA_WORK.md`.

To measure the three models under increasing load and plot the results (needs Python 3 with matplotlib):

```bash
java -cp target/classes com.northeastern.cs5010.bench.BenchmarkMain --load-sweep 1,2,4,8,16 --csv results-pi.csv
python3 scripts/plot_benchmarks.py results-pi.csv:Pi results-mac.csv:Mac --out docs/plots
```

The charts from the Raspberry Pi and a MacBook Air are in `docs/plots/`, with the numbers in `SHRAAVYA_WORK.md` under "Phase 5". Threads with locks is fastest at every load; actors and channels gain throughput as clients are added, and on the Pi actor read p99 grows from 110 us at 4 clients to 821 us at 16.

## Feature Status

| Functional Requirement (from Phase 1) | Status | Where to Find It |
|---|---|---|
| FR1: Actor with private state and a mailbox, one message at a time | Complete | `actors/Actor`, `actors/Mailbox`, `actors/ActorRunner` |
| FR2: Asynchronous send through an actor reference | Complete | `ActorSystem.send()`, `actors/ActorRef`; to actors on other nodes through `transport/RemoteRouter` and `ActorSystem.actorFor()` |
| FR3: Per sender message order | Complete | `actors/Mailbox` (FIFO), `transport/FramedTransport` (one ordered inbox per sender) |
| FR4: Supervision tree with restart, stop, escalate | Complete | `actors/Supervision`, `ActorSystem.handleFailure()`, `ActorSystem.spawnChild()` |
| FR5: Restart budget of N restarts within T seconds | Complete | `actors/RestartBudget`; an exhausted budget escalates |
| FR6: Encode messages and actor snapshots | Complete | `transport/FramedTransport` (length prefixed frames), `migration/HandoffMessage`, `MigratableActor.snapshot()` / `restore()` |
| FR7: Location registry with node, epoch, and status | Complete | `transport/LocationRegistry` (`beginMigration`, `commitMigration`, epoch fencing) |
| FR8: Live migration with the handoff protocol | Complete | `migration/MigrationManager.migrate()` |
| FR9: Buffer messages during migration and deliver in order | Complete | `MigrationManager` (buffer carried in COMMIT, FORWARD for late messages, ordered retried outbox, DRAINED fence) |
| FR10: Abort and restore at the source | Complete | `MigrationManager` (ABORT path, QUERY to resolve an in doubt result) |
| FR11: Automatic migration on a load threshold | Complete | `migration/AutoMigrator` (mailbox depth or CPU load, cooldown); `NodeMain --auto-migrate` |
| FR12: Per actor metrics (mailbox depth, processing time, current node) | Complete | `ActorSystem.processedCount()` / `averageProcessingMicros()`, `LocalActorHost.metrics()`; `metrics <actor>` in the node shell |
| FR13: Workload generator and failure injection harness | Complete | `bench/WorkloadGenerator`; actor crashes: `bench/FaultInjectionHarness`; network delay, lost messages, partitions: `bench/ChaosTransport`, `bench/MigrationFaultHarness` |
| FR14: Same workload on threads with locks and channel baselines | Complete | `baselines/LockedCounterService`, `baselines/ChannelCounterService`, `baselines/ActorCounterService` |
| UC1: Live migration under load | Complete (Raspberry Pi and laptop) | `MigrationManagerTest` over real TCP sockets; manual and automatic migration from the Pi to a MacBook Air with `NodeMain` (results in `SOHAN_WORK.md` under "Pi evaluation") |
| UC2: Supervised failure recovery | Complete | `SupervisionTest`, `FaultInjectionHarnessTest`, `HostSupervisionTest` (migrated actors) |

## Phase 2 Feedback and How We Addressed It

| Phase 2 feedback | What we changed | Commit (author) | Tests |
|---|---|---|---|
| `LocationRegistry` and `LocalTransport` aren't connected to `ActorSystem` yet | `RemoteRouter` connects an `ActorSystem` to a `LocationRegistry` and a transport (`LocalTransport`, TCP, or TLS). Every actor that starts is registered under its name and announced to the other nodes. `ActorSystem.send()` hands a message for an actor on another node to the router, which looks up the node in the registry and sends it. `ActorSystem.actorFor(name)` finds an actor on any node. | "Route ActorSystem messages to other nodes through the location registry and transport" (Sohan) | `RemoteRouterTest` (14): 1,000 round trips over `LocalTransport` and over TCP, all replies once and in order; nodes starting in any order; unknown nodes and actors become dead letters |
| A small demo showing messages flowing would help | `examples/PingPongDemo` runs two `ActorSystem`s, `edge` and `cloud`, and prints every hop of a ping-pong exchange between them, over `LocalTransport` or with `--tcp` over real sockets (see "Messages between two ActorSystems" above) | "Add a two-node ping-pong demo of messages flowing between ActorSystems" (Shraavya) | `PingPongDemoTest` (6): both transports, 500 pings in order, every reply exactly once, the printed hops, the command line |
| `ActorSystem` uses a fixed pool of 10 threads and each runner blocks on `take()`, so an 11th actor would never run | Since Phase 3 every actor runs on its own virtual thread (`Executors.newVirtualThreadPerTaskExecutor()`), with no upper limit. A runner waiting in `take()` parks only its virtual thread. Testing this found a second limit: actor locks used `synchronized`, which on Java 21 pins a blocked virtual thread to an OS thread, so only as many actors as CPU cores could block inside `receive` at once. The locks are now `ReentrantLock`s. | "Test that thousands of actors run at once on virtual threads" (Anusha) | `ManyActorsTest` (3): an 11th actor runs while 10 others are blocked; 2,000 actors blocked inside `receive` at the same time (only 2 could before the lock change); a new actor runs at once next to 500 idle ones |
| Some `ActorSystemTest` checks assert `depth >= 0`, which is always true | `ActorSystemTest` now checks what was actually processed: the exact message, 1,000 numbered messages processed once each in send order, each sender's order kept with 4 senders at once, a mailbox depth of exactly 3 while the actor is busy and 0 after, and dead letters after a stop. A similar always true check in `MigrationManagerTest` (`durationMillis() >= 0`) was also replaced. | "Check message processing and order in ActorSystemTest" (Shraavya); `MigrationManagerTest` in Anusha's commit above | `ActorSystemTest` (7). The order checks fail if the mailbox is changed to break order. |
| The README mentions JSON serialization, which isn't in the code | JSON is not used and is not planned. Messages, handoff messages, and snapshots use a fixed text encoding (see "Scope and Design Changes" below). The unused Jackson dependency is removed from `pom.xml`, and the `ActorRef` Javadoc now says that messages to other nodes are sent as text, not with Java serialization. | "Remove unused Jackson dependency and answer Phase 2 feedback in the README" (Shraavya); Javadoc in Sohan's commit above | The build and all tests run without Jackson |
| The README mentions verified invariants, which aren't in the code | The handoff invariants (I1 no loss, I2 no duplication, I3 one live location, plus per sender order) are argued in prose in `ANUSHA_WORK.md` ("Correctness argument") and checked by tests, not formally verified. Formal verification, for example a TLA+ model of the handoff, is planned and is not in the code. | Same README commit (Shraavya) | Every migration test checks count, sum, and order of numbered messages; `NetworkFaultTest` and `BenchmarkMain --net-faults` check all three invariants on randomized runs with delay, lost messages, and partitions |

The other thread pools in the code are not actor runners: `MigrationManager` and `AutoMigrator` each use a few single threads for the protocol, timers, and retries, and `LocalActorHost` gives each migratable actor its own virtual thread.

## Scope and Design Changes Since Phase 1

| Change | Reason |
|---|---|
| Mutual TLS 1.3 with one certificate per node, signed by a cluster CA, instead of a shared key over TLS | Each node proves its own identity, and a node without a certificate from the cluster CA fails the handshake and is refused. No single secret is shared by every node. |
| Handoff redesigned as a two phase exchange (PREPARE / PREPARED, then COMMIT / COMMITTED, with ABORT and QUERY) | Every step is acknowledged, so each crash point has a defined recovery. Buffered messages travel inside COMMIT, and QUERY settles a migration whose outcome is unknown. |
| Each actor runs on its own Java 21 virtual thread instead of a shared dispatcher pool, and actor locks are `ReentrantLock`s instead of `synchronized` | Virtual threads make one thread per actor cheap, which keeps the runtime simple and lets thousands of actors run on the Pi. On Java 21 a virtual thread blocked inside `synchronized` stays pinned to an OS thread, which limited blocked actors to the number of CPU cores; `ReentrantLock` removes that limit. |
| Handoff messages, snapshots, and messages between `ActorSystem`s use a fixed text encoding instead of Jackson JSON | The decoder only accepts the known message types, which avoids the risks of general purpose deserialization. JSON is not used anywhere, and Jackson has been removed from `pom.xml`. |
| Custom benchmark runner instead of JMH | The comparison needs many client threads, a correctness check of the final totals, and timing that includes queued asynchronous writes. This is a whole system measurement rather than a microbenchmark. |
| Location registry kept in memory instead of persisted to disk | Actor state is in memory by design (persistence is out of scope), so after a restart a saved registry would point to actors that no longer exist. |
| Two additions to the handoff protocol: an ordered, retried outbox per peer, and a DRAINED message that fences a new location until the old one has forwarded everything | Network fault injection showed that forwarded messages could be lost during a partition, and could arrive out of order when an actor moved back toward its sender. Both are fixed, and the fault runs now show no loss and no reordering. |
| Migrated actors are supervised by their host, which acts as the root of the tree on that node | Migratable actors run in `LocalActorHost`, so the host applies the same `Supervision` policies and restart budget as the `ActorSystem`. |
| No per sender sequence numbers on messages | Phase 1 planned a sequence number per sender, checked at the destination. The handoff protocol already delivers each message from exactly one place and in order (argued in `ANUSHA_WORK.md`), and the fault runs measured 0 duplicates in 900,000 messages, so the extra check was not added. Details in `ANUSHA_WORK.md` under "Phase 5". |
| Frame size limit raised from 1 MiB to 8 MiB | Needed to migrate an actor with 1 MB of state, the largest size in the Phase 1 performance plan. |
| Work split changed from the Phase 1 timeline: Anusha owns supervision and the correctness argument together with the handoff; Shraavya owns both baselines, the harness, and benchmarks | Supervision is part of `ActorSystem`, so it stayed with the actor core. The baselines and the harness share the workload code, so one person owns them. |

## Design Patterns and Principles Applied

| Pattern / Principle | Where | Why |
|---|---|---|
| Template Method | `FramedTransport` with `TCPTransport` and `TlsTransport`; `Actor` with `preStart` / `receive` / `postStop` | The frame codec and per sender inboxes are written once; subclasses supply only the socket handling. Actors override hooks and the runtime controls the lifecycle. |
| Strategy | `CounterService` with three implementations; `Supervision` policy per actor | The benchmark runner works against the interface, so all three models run identical code. Each actor's failure handling is chosen by its policy without changing `ActorSystem`. |
| Dependency Injection / Dependency Inversion | `MigrationManager(ActorHost, LocationRegistry, AsyncTransport, ...)`; `ActorSystem(name, clock)` | The migration manager depends on interfaces, so tests run it over real TCP or over a faulty transport. The injected clock lets restart budget tests control time. |
| Static Factory Methods | `HandoffMessage.prepare()`, `commit()`, `forward()`; `Supervision.restart()`, `stop()`, `escalate()` | Each message or policy is built through a named method that fills only the fields that type uses. |
| Decorator | `ChaosTransport` (and the test doubles `FaultyTransport`, `FlakyLink`) wrap a real transport | Delay, lost messages, and partitions are added around an unchanged transport, so the migration code under test is the production code. |
| Observer | `AsyncTransport.setListener()` pushes inbound messages to `MigrationManager` | The transport does not know about migration; the manager subscribes to what arrives. |
| Immutable value objects | Records: `HandoffMessage`, `Supervision`, `NodeConfig`, `WorkloadSpec`; registry entries replaced atomically | Immutable data can be shared between threads safely, and the registry never shows a half updated entry. |
| Sealed types with pattern matching | `ChannelCounterService.Request`, `ActorCounterService.ShardActor` | The compiler checks that every request type is handled. |
| Single Responsibility / information hiding | `NodeConfig` parses arguments, `NodeShell` parses commands, `MigrationManager` runs the protocol; `ActorCell` is package private | Each class has one job, and actor state can only be reached through messages. |

## Testing

- **Unit tests:** JUnit 5, 138 tests for the actor core, supervision, many actors at once, and per actor metrics (`ActorSystemTest`, `SupervisionTest`, `ManyActorsTest`, `ProcessingMetricsTest`), frame codec and registry (`FramedTransportTest`, `LargeFrameTest`, `LocationRegistryTest`, `LocationRegistryMigrationTest`, `LocalTransportTest`), handoff messages, hosts and host supervision (`HandoffMessageTest`, `LocalActorHostTest`, `HostSupervisionTest`, `ActorMetricsTest`, `CounterActorTest`, `NodeConfigTest`, `NodeMainTest`), the three baselines (a shared contract test for each model), and the workload generator, percentiles, and benchmark runner.
- **Integration tests:** 127 tests that run whole workflows across nodes:
  - `RemoteRouterTest` (14): two `ActorSystem`s exchanging messages through the location registry, over `LocalTransport` and over TCP
  - `PingPongDemoTest` (6): the two node demo over both transports, every reply once and in order
  - `MigrationManagerTest` (24): migration over TCP while messages keep arriving, chained forwarding, unreachable destination (UC1 flow A1), lost replies with abort or in doubt recovery (flow A2), duplicate PREPARE
  - `ReliableForwardingTest` (5): forwards across a down link are retried in order instead of lost; an actor moving back toward its sender gets that sender's messages in order
  - `AutoMigratorTest` (10): automatic migration on mailbox depth and CPU load, cooldown, and no lost messages when it fires under load
  - `NetworkFaultTest` (7): randomized live migrations under delay, lost protocol messages, and partitions, checking no loss, no duplicates, order, and one live copy
  - `PauseTimeTest` (4): a 1 MB actor migrating over TCP and the `pause` command
  - `TCPTransportTest` and `TlsTransportTest` (26): real sockets, reconnects, untrusted peers
  - `ReconnectBackoffTest` (7): the wait after failed connections doubles up to 2 s and resets on success; over real TCP a sender reaches a receiver that starts late
  - `NodeShellTest` (9): the node CLI
  - `FaultInjectionHarnessTest` (7): supervised workers under injected crashes with no lost jobs
  - `BenchmarkMainTest` (8): the full benchmark run and the load sweep
- **Coverage:** about 96% of instructions and 91% of branches (JaCoCo). By package: transport 97%, migration 96%, actors 93%, baselines 94%, bench 97%, examples 95%.
- All 265 tests pass with `mvn clean test`, and GitHub Actions runs them on every push.
- **Phase 4 QA document:** [`docs/Phase4_QA_Documentation.pdf`](docs/Phase4_QA_Documentation.pdf) lists all 50 documented tests with their requirement, expected and observed results, and status, plus the defects found, coverage, and a summary.
- **Correctness:** the handoff invariants are argued in `ANUSHA_WORK.md` and checked by the tests and fault runs above. They are not formally verified; a formal model is planned (see "Phase 2 Feedback").
- **Fault runs:** 200 randomized runs per fault mix (delay, lost protocol messages, partitions), as Phase 1 planned; Phase 3 had used 50. On Linux, 1,800 runs found a rare reordering that 50 runs had missed: 5 of 540,000 messages out of order after an actor moved back to its old node. It is fixed in `MigrationManager` (D-08), and 1,200 runs after the fix had 0 lost, 0 duplicated, 0 out of order, and never two live copies. On the Raspberry Pi, 150 runs had no violations. Details are in `SHRAAVYA_WORK.md`.

```bash
mvn clean test                                   # all tests and the JaCoCo report
mvn test -Dtest='MigrationManagerTest,ReliableForwardingTest,AutoMigratorTest,NetworkFaultTest,PauseTimeTest,TCPTransportTest,TlsTransportTest,ReconnectBackoffTest,NodeShellTest,FaultInjectionHarnessTest,BenchmarkMainTest,RemoteRouterTest,PingPongDemoTest'   # integration tests only
mvn test -Dtest='SupervisionTest'                # one suite
```

## Known Issues

- The Raspberry Pi results (full test suite, benchmarks, migration pause time for 1 KB, 100 KB and 1 MB over Wi-Fi, and manual and automatic migration to a laptop) are in `SOHAN_WORK.md` under "Pi evaluation", and a migration from the Pi to the laptop over mutual TLS (all 2,000 messages once and in order, 1 MB pause mean 148 ms) is under "Phase 5". The randomized network fault runs put both nodes on one machine (a Linux machine or the Pi), not on two machines.
- The fault injection covers actor crashes, message delay, lost protocol messages, and partitions. A whole node crashing in the middle of a handoff is not injected yet.
- If the old node never sends DRAINED (for example it crashed), the new node releases the messages it holds after the drain timeout (10 s), so order is only guaranteed while the old node is alive.
- While a link is down, forwarded messages wait in memory on the sending node; they are not persisted and are lost if that node stops.
- The location registry is in memory only. Automatic migrations are written to the log with the actor, destination, outcome, and duration, but not the source node or epoch; manual ones are only printed by the CLI.
- An inbound connection refused by TLS is dropped without a log entry.
- Messages between `ActorSystem`s on different nodes must carry text payloads; other payloads are refused with an error. Actor names must be unique across nodes, because other nodes address an actor by name.
- The ping-pong demo runs both nodes in one process. Two separate machines use `NodeMain`.
- The handoff invariants are tested, not formally verified (formal model planned).

## Team Contributions (Phase 3, Phase 2 Feedback, Phase 4, and Phase 5)

| Member | Contributions | Commits (these phases, total) |
|---|---|---|
| Sohan Mahesh | Transport layer: TCP and mutual TLS with a shared frame codec; location registry with epochs; `RemoteRouter` connecting `ActorSystem`s across nodes (Phase 2 feedback); automatic migration and per actor metrics (FR11, FR12); Raspberry Pi deployment and evaluation (Phase 4); tests for these; his parts of this README and `SOHAN_WORK.md`; the Phase 4 QA document in `docs/`; reconnect backoff in both transports and a Pi to Mac migration over mutual TLS (Phase 5) | 12 (15) |
| Anusha Ravi Kumar | Actor core and supervision tree with the restart budget; migration handoff protocol with abort and in doubt recovery; reliable ordered forwarding; node command line and correctness argument; thousands of actors on virtual threads (Phase 2 feedback); fix for the reordering bug D-08 (Phase 4); the per sender sequence number decision (Phase 5); tests for these; her parts of this README and `ANUSHA_WORK.md` | 11 (14) |
| Shraavya Kishan Bharadwaj | Threads with locks and channel baselines; workload generator and benchmarks; crash and network fault injection harnesses; GitHub Actions CI; `ActorSystemTest` checks, the two node demo, and Jackson removal (Phase 2 feedback); 200 run fault sets that found D-08 and the README code example (Phase 4); the load sweep and result plots for the Pi and a Mac (Phase 5); tests for these; her parts of this README and `SHRAAVYA_WORK.md` | 11 (14) |

Anusha's total includes one Phase 3 commit (21c8a8d) made under her Northeastern email.
