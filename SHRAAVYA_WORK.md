# Shraavya's Work: Testing & Baselines

## Phase 2

### Build & Test Infrastructure
- Maven configuration (pom.xml)
- JUnit 5 test suite
- JaCoCo code coverage reporting
- Example actors for end-to-end testing
- .gitignore and project structure

## Phase 3

Phase 3 compares EdgeActors with two conventional concurrency models on the
same workload, and measures how supervision behaves when actors crash.

### Baselines (`com.northeastern.cs5010.baselines`)

All three models implement one interface, `CounterService` (increment a key,
read a key, read the total), so the benchmark runs identical code against each.

| Model | Class | How it works |
|---|---|---|
| threads+locks | `LockedCounterService` | Shared counters protected by striped `ReentrantLock`s. `total()` takes every stripe in a fixed order, so it sees a consistent snapshot and cannot deadlock. |
| channels | `ChannelCounterService` | CSP / Go style. Each shard is owned by one thread that reads requests from a bounded `BlockingQueue`; only that thread touches the shard's counters, so no locks. Reads get their answer through a reply future. |
| actors | `ActorCounterService` | Each shard is a supervised EdgeActors actor (`ShardActor`) reached only through `ActorSystem.send`. Adds what the framework gives: addressing by `ActorRef`, supervision, and virtual-thread mailboxes. |

### Workload generator (`com.northeastern.cs5010.bench`)

- `WorkloadSpec`: clients, operations per client, key count, read ratio,
  hot-spot skew (for example 80% of traffic on 20% of keys), and a seed.
- `WorkloadGenerator`: builds each client's operation list up front from a
  seeded `SplittableRandom`, so every model gets exactly the same operations
  and generation time is not part of the measurement.
- `BenchmarkRunner`: starts all client threads together behind a latch, times
  from the start until `total()` returns (so queued asynchronous writes are
  counted), records read latency, and checks the final total equals the number
  of writes, catching lost or duplicated updates.
- `LatencyRecorder`: nearest-rank p50 / p95 / p99.

### Failure injection harness

- `FaultPlan`: decides deterministically from a seed (SplitMix64) which job IDs
  crash, so a run can be repeated exactly.
- `FaultInjectionHarness`: sends jobs round-robin to supervised `Worker`
  actors; planned jobs throw. It then accounts for every job:
  `lost = jobs - processed - crashed - dead letters`, which must be 0.
  It also counts duplicates, workers still alive, and recovery time (from a
  crash to that worker's next successful job; back-to-back crashes on the same
  worker count as one outage).
- Writing this harness found a real bug: a message sent at the same moment an
  actor stopped could disappear without being counted. The fix is in
  `ActorSystem.send` / `ActorCell.process` (Anusha's code, committed by her).

### Benchmark CLI and report

`BenchmarkMain` runs all three models (warm-up runs, then repeated measured
runs; the median-throughput run is reported) and prints a Markdown table, an
optional CSV file, and with `--faults` a failure-injection table at crash rates
0, 0.1%, 1% and 5% with a generous restart budget, plus one row with a tight
budget (3 restarts per minute) to show the budget stopping a worker.

```
mvn -q compile
java -cp target/classes com.northeastern.cs5010.bench.BenchmarkMain --faults 2>/dev/null
java -cp target/classes com.northeastern.cs5010.bench.BenchmarkMain \
    --clients 4 --ops 50000 --keys 1000 --shards 4 --read-ratio 0.1 \
    --hot 0.2:0.8 --seed 42 --warmup 1 --repeat 5 --csv results.csv --faults
```

`2>/dev/null` hides the expected warnings the actor system logs when the
tight-budget row stops its workers.

### Example output (2-core cloud VM, sanity check, not the final numbers)

| Model | Ops | Throughput (ops/s) | Read p50 (us) | Read p99 (us) | Correct |
|---|---:|---:|---:|---:|---|
| threads+locks | 200000 | ~13,000,000 | 0.1 | 0.9 | yes |
| channels | 200000 | ~830,000 | 28.2 | 123.2 | yes |
| actors | 200000 | ~860,000 | 22.0 | 144.0 | yes |

Failure injection: at every crash rate with the generous budget, 0 lost,
0 duplicates and all workers alive; only the planned jobs fail. With the tight
budget both workers stop and the remaining jobs are counted as dead letters,
still 0 lost.

Reading the numbers: threads+locks is far faster for this tiny operation
because an increment is a few nanoseconds and the lock is rarely contended;
both message-passing models pay for a queue hand-off per operation. Actors
cost about the same as raw channels while adding supervision and addressing.

### Results on the Raspberry Pi and cloud node

The Pi and laptop runs of these benchmarks are recorded in `SOHAN_WORK.md`
under "Pi evaluation".

### Network fault injection

The crash harness above covers actor failures. These classes add the
network faults from the Phase 1 plan: message delay, lost protocol messages,
and network partitions, injected into real live migrations.

- `ChaosTransport` wraps a real transport. **Delay:** each send waits a
  random time first, in the sending thread, so messages to one node stay in
  order as over TCP. **Lost protocol messages:** PREPARE, PREPARED, REJECT,
  COMMIT, COMMITTED, ABORT and QUERY are dropped with a given probability;
  FORWARD and DRAINED belong to the ordered data stream, which TCP does not
  lose on a working link. **Partition:** while the shared `Network` is cut,
  every send fails with an IOException in both directions.
- `SequenceRecorder` is a migratable actor that records exactly which
  numbered messages arrived, so loss, duplication and reordering can be told
  apart, and its record moves with it.
- `MigrationFaultHarness` runs randomized live migrations: two real nodes
  ("pi" and "cloud") over TCP on one machine, a client streaming numbered
  messages through the Pi, a migration to the cloud at a random moment
  (sometimes back again), random delays, lost replies, and a partition at a
  random time for a random length. Migrations left IN_DOUBT are resolved after
  the network heals. A monitor thread samples both nodes throughout.
- Checked on every run: **I1** every accepted message arrived (a send that
  failed with an error was reported to the client and is not lost); **I2** no
  message arrived twice, and none reported as failed arrived anyway;
  **order** numbers arrived in increasing order; **I3** never two active
  copies, and exactly one at the end; and no migration left undecided.

```
java -cp target/classes com.northeastern.cs5010.bench.BenchmarkMain --net-faults 200 2>/dev/null
```

The first runs found two real protocol bugs: messages lost when a forward hit
a partitioned link, and reordering when an actor moved back toward its
sender. Both were fixed in `MigrationManager` (see `ANUSHA_WORK.md`). After the
fix, 50 randomized runs per row on a 2-core cloud VM:

| Faults injected | Runs | Sent | Accepted | Reported to sender | Lost | Duplicates | Out of order | Two live copies | Committed | Aborted | In doubt, resolved | Unresolved | Partitions | Protocol msgs lost | Sends refused by partition |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| delay up to 3 ms | 50 | 15000 | 15000 | 0 | 0 | 0 | 0 | 0 | 75 | 0 | 0 | 0 | 0 | 0 | 0 |
| delay up to 2 ms, 10% of protocol messages lost | 50 | 15000 | 15000 | 0 | 0 | 0 | 0 | 0 | 62 | 13 | 1 | 0 | 0 | 31 | 0 |
| delay up to 2 ms, 5% of protocol messages lost, partition in 100% of runs | 50 | 15000 | 12957 | 2043 | 0 | 0 | 0 | 0 | 34 | 41 | 1 | 0 | 50 | 10 | 2329 |

Every row: 0 lost, 0 duplicates, 0 out of order, never two live copies,
and every migration decided. "Reported to sender" are sends made during a
partition, which failed with an error the client saw.

### Continuous integration

`.github/workflows/ci.yml` runs `mvn -B clean verify` on Java 21 (Temurin) for
every push to `main` and every pull request, and keeps the JaCoCo coverage
report as a build artifact (plus the Surefire reports when a test fails).

### Tests

| Test class | What it checks |
|---|---|
| `CounterServiceContract` (+ one subclass per model) | Same contract for all three: counts, no lost/duplicated updates with 8 threads x 5000 increments, key range, bad config, idempotent close; channel and actor models also reject use after close and give read-your-writes |
| `WorkloadGeneratorTest` | Same seed gives the same ops, clients differ, read ratio and hot-spot skew within 1%, validation |
| `LatencyRecorderTest` | Nearest-rank percentiles, merging, empty and invalid input |
| `BenchmarkRunnerTest` | Every model processes the workload correctly with the same writes; failures surface; wrong totals flagged |
| `FaultInjectionHarnessTest` | No faults; recovery from 2% crashes with 0 lost; exhausted budget stops workers with 0 lost; stop policy; plan determinism and rate |
| `BenchmarkMainTest` | Full CLI run with CSV and fault table, defaults, bad arguments return exit code 2, report formatting |
| `NetworkFaultTest` | Partitions cut both directions until healed; only requests and replies are dropped; delays keep order; the recorder detects loss, duplicates and reordering; all invariants hold under delay, lost replies and partitions; the `--net-faults` table |

51 tests; about 97% instruction and 90% branch coverage for the `baselines`
and `bench` packages. Stable over repeated runs, including runs pinned to a
single CPU core.

### Phase 2 feedback: real `ActorSystemTest` checks, a two node demo, and README fixes

Phase 2 feedback asked for three things in my areas: test checks that mean something, a small demo of messages flowing between nodes, and a README that matches the code.

- **`ActorSystemTest` (7 tests).** Three checks asserted `depth >= 0`, which is always true. Each test now checks what the actor actually processed:
  - one message is processed exactly once, the mailbox is empty after, and there are no dead letters;
  - 1,000 numbered messages are processed once each, in the order they were sent;
  - 4 senders sending 250 messages each at the same time: every sender's messages keep their order and none are lost;
  - while an actor is busy with one message, the 3 messages sent after it show a mailbox depth of exactly 3, and 0 once they are done;
  - messages to a stopped actor, or to an actor that never existed, are counted as dead letters and never processed.

  The waits poll for the expected count instead of sleeping a fixed time. To check the tests can fail, I changed the mailbox to hand out the newest message first: the three order tests failed, as they should.
- **`examples/PingPongDemo`.** Two `ActorSystem`s, `edge` and `cloud`, each with its own `LocationRegistry`, transport, and `RemoteRouter` (Sohan's), in one process. The edge node finds `pong` through its registry, sends numbered pings, and the cloud node replies to each one. Every hop is printed, then a summary checks that every reply arrived exactly once and in order, with the router counters and dead letters. `--tcp` uses real sockets on 127.0.0.1 instead of `LocalTransport`; `--count N` sets the number of pings. Exit code 0 means everything arrived in order, 1 means it did not, 2 means bad arguments.

  ```bash
  mvn -q compile
  java -cp target/classes com.northeastern.cs5010.examples.PingPongDemo --tcp --count 10
  ```
- **`PingPongDemoTest` (6 tests).** Both transports with 20 pings, 500 pings in order, every reply exactly once, the printed hops and summary, the result check itself, and the command line (including bad arguments).
- **README and `pom.xml`.** Removed the unused `jackson-databind` dependency (nothing imported it). The README now says JSON is not used, says the handoff invariants are tested but not formally verified (a formal model is planned), and has a "Phase 2 Feedback and How We Addressed It" table that maps each comment to its change, commit, and tests. Test counts (256), coverage, and commit counts are updated.

All tests pass, repeatedly and when pinned to a single CPU core.

### Phase 4: 200 fault runs per mix, and a README code example

Phase 1 planned 200 randomized migration runs per fault mix; Phase 3 ran 50. Running `BenchmarkMain --net-faults 200` (300 numbered messages per run) three times on a Linux machine found a bug the smaller runs had missed:

| Runs | Lost | Duplicates | Out of order | Two live copies |
|---|---:|---:|---:|---:|
| Before the fix: 3 sets x 600 runs (540,000 messages) | 0 | 0 | 5 | 0 |
| After the fix: 2 sets x 600 runs, different seeds (360,000 messages) | 0 | 0 | 0 | 0 |
| Raspberry Pi: 150 runs, before the fix (45,000 messages) | 0 | 0 | 0 | 0 |

The out of order messages came from a gap in `MigrationManager.send()` and `onForward()`: an actor moving back to its old node could let an older message arrive after newer ones. Anusha fixed it (D-08, `ANUSHA_WORK.md`). At about one message in 100,000, 50 runs per mix were too few to show it, which is why Phase 1 asked for 200.

The README now has a short code example ("Writing an actor"): a complete 19 line program that defines an actor, starts a system, and sends it messages, for the Phase 1 usability requirement (under 30 lines, following the README).

## Phase 5

### Load sweep and result plots (Phase 1 SRS)

Phase 1 planned to measure the three models under increasing load and to plot the results from the benchmark CSV. `BenchmarkMain --load-sweep 1,2,4,8,16` runs the whole comparison once per client count, with the same operations per client, so the total load grows with the number of clients. It prints one table with a row per client count and model, and `--csv` writes every row (the CSV already has a `clients` column). Without `--load-sweep` the benchmark runs exactly as before. Each client count must be at least 1.

`scripts/plot_benchmarks.py` reads one CSV per machine and draws two charts with one panel per machine and one line per model: throughput against client threads, and read latency p99 against client threads (both on log scales). It needs matplotlib.

```bash
java -cp target/classes com.northeastern.cs5010.bench.BenchmarkMain --load-sweep 1,2,4,8,16 --csv results-pi.csv
python3 scripts/plot_benchmarks.py results-pi.csv:"Raspberry Pi (4 cores)" results-mac.csv:"MacBook Air (10 cores)" --out docs/plots
```

Tests (`BenchmarkMainTest`, 2 new): a sweep over 1, 2 and 4 clients runs every model at each count and writes one CSV row each (9 rows and a header); a client count of 0, a non-number, or a missing list is rejected. All 265 tests pass.

### Results: Raspberry Pi and MacBook Air

Run on December 11, 2026 with the defaults (50,000 operations per client, 1,000 keys, read ratio 0.1, seed 42, shards = cores, 1 warm-up and 3 measured runs per model, median reported). Raspberry Pi 4: Linux aarch64, 4 cores, Java 21.0.13.1. MacBook Air: macOS aarch64, 10 cores, Java 21.0.2. Every one of the 30 rows gave the correct totals. The raw CSVs are `docs/plots/sweep-pi.csv` and `docs/plots/sweep-mac.csv`.

![Throughput as load grows](docs/plots/throughput_vs_clients.png)

![Read latency p99 as load grows](docs/plots/read_p99_vs_clients.png)

Throughput (operations per second):

| Clients | Pi: threads+locks | Pi: channels | Pi: actors | Mac: threads+locks | Mac: channels | Mac: actors |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4,843,374 | 203,197 | 203,516 | 108,313,025 * | 540,489 | 845,422 |
| 2 | 6,562,277 | 573,275 | 595,764 | 23,927,979 | 774,289 | 940,511 |
| 4 | 10,557,124 | 1,068,698 | 900,328 | 26,160,889 | 923,060 | 1,263,579 |
| 8 | 9,226,459 | 1,458,340 | 1,113,604 | 25,709,970 | 1,465,947 | 2,875,122 |
| 16 | 8,873,561 | 1,645,598 | 1,227,724 | 20,689,031 | 2,627,210 | 3,696,320 |

Read latency p99 (microseconds):

| Clients | Pi: threads+locks | Pi: channels | Pi: actors | Mac: threads+locks | Mac: channels | Mac: actors |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0.4 | 52.2 | 87.4 | 0.0 * | 22.0 | 21.8 |
| 2 | 1.2 | 46.2 | 59.1 | 0.4 | 29.9 | 29.1 |
| 4 | 1.8 | 58.5 | 109.8 | 0.9 | 39.5 | 41.0 |
| 8 | 0.7 | 113.7 | 254.8 | 7.3 | 75.0 | 40.1 |
| 16 | 0.6 | 220.1 | 821.1 | 30.2 | 106.0 | 127.3 |

\* The Mac threads+locks run with 1 client finished in 0.5 ms, too short to time reliably, and its p99 is below the timer's 0.1 us resolution, so this point is left out of the latency chart.

What the sweep shows:
- **Threads with locks is fastest at every load on both machines**, by about 5x to 31x in throughput (leaving out the 1 client Mac point), because each operation is a short lock and a map update with no message passing. Its latency stays under 2 us on the Pi.
- **Actors and channels scale with clients.** On the Pi, actor throughput grows from 203,516 ops/s at 1 client to 1,227,724 at 16; on the Mac from 845,422 to 3,696,320. Channels grow from 203,197 to 1,645,598 on the Pi and from 540,489 to 2,627,210 on the Mac.
- **Past the Pi's 4 cores, actors gain little throughput and pay in latency.** From 4 to 16 clients actor throughput on the Pi rises 36% (900,328 to 1,227,724) while read p99 rises from 109.8 us to 821.1 us, with more clients sharing the same 4 shards. On the Mac, with 10 cores and 10 shards, actors keep scaling to 16 clients and p99 stays at 127.3 us.
- **On the Mac, actors are ahead of channels at every load** (3,696,320 vs 2,627,210 ops/s at 16). On the Pi the two are level at 1 and 2 clients, and channels are ahead from 4 clients up (1,645,598 vs 1,227,724 at 16).

