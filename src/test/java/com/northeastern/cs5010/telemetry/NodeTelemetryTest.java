package com.northeastern.cs5010.telemetry;

import static org.junit.jupiter.api.Assertions.*;

import com.northeastern.cs5010.migration.CounterActor;
import com.northeastern.cs5010.migration.LocalActorHost;
import com.northeastern.cs5010.migration.MigratableActor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** One reading of a node: machine health plus actor activity, mapped to the eight fields. */
class NodeTelemetryTest {

    private static final long SECOND = 1_000_000_000L;

    private static SystemStats fakeStats() throws Exception {
        Path temp = Files.createTempFile("thermal", ".txt");
        Files.writeString(temp, "65000\n");
        temp.toFile().deleteOnExit();
        Path meminfo = Files.createTempFile("meminfo", ".txt");
        Files.writeString(meminfo, "MemTotal: 1000 kB\nMemAvailable: 600 kB\n");
        meminfo.toFile().deleteOnExit();
        return new SystemStats(temp, meminfo, () -> 0.5);
    }

    private static LocalActorHost host() {
        return new LocalActorHost(Map.of(CounterActor.TYPE, CounterActor::new));
    }

    private static void sendNumbers(LocalActorHost host, String actorId, int from, int to) throws Exception {
        for (int i = from; i <= to; i++) {
            host.deliver(actorId, Integer.toString(i));
        }
        assertTrue(host.awaitIdle(actorId, Duration.ofSeconds(5)));
    }

    @Test
    void sampleCombinesMachineHealthAndActorActivity() throws Exception {
        LocalActorHost host = host();
        AtomicLong clock = new AtomicLong();
        NodeTelemetry telemetry = new NodeTelemetry(host, () -> 3, fakeStats(), clock::get);
        host.install("c", CounterActor.TYPE, null);
        sendNumbers(host, "c", 1, 10);

        clock.set(2 * SECOND);
        NodeTelemetry.Sample s = telemetry.sample();
        assertEquals(65.0, s.cpuTemperatureCelsius(), 1e-9);
        assertEquals(50.0, s.cpuLoadPercent(), 1e-9);
        assertEquals(40.0, s.memoryUsedPercent(), 1e-9);
        assertEquals(1, s.healthCode(), "65 C is warm");
        assertEquals(0, s.deepestMailbox());
        assertEquals(1, s.actorsHosted());
        assertEquals(3, s.migrationsCommitted());
        assertEquals(5.0, s.messagesPerSecond(), 1e-9, "10 messages in 2 seconds");
        assertArrayEquals(new double[] {65, 50, 40, 1, 0, 1, 3, 5}, s.fields(), 1e-9);
        host.stop("c");
    }

    @Test
    void rateCountsOnlyNewMessagesSinceTheLastSample() throws Exception {
        LocalActorHost host = host();
        AtomicLong clock = new AtomicLong();
        NodeTelemetry telemetry = new NodeTelemetry(host, () -> 0, fakeStats(), clock::get);
        host.install("c", CounterActor.TYPE, null);
        sendNumbers(host, "c", 1, 4);
        clock.set(SECOND);
        assertEquals(4.0, telemetry.sample().messagesPerSecond(), 1e-9);

        clock.set(2 * SECOND);
        assertEquals(0.0, telemetry.sample().messagesPerSecond(), 1e-9, "nothing new");

        sendNumbers(host, "c", 5, 10);
        clock.set(5 * SECOND);
        assertEquals(2.0, telemetry.sample().messagesPerSecond(), 1e-9, "6 messages in 3 seconds");

        assertEquals(0.0, telemetry.sample().messagesPerSecond(), 1e-9, "no time passed");
        host.stop("c");
    }

    @Test
    void actorsThatLeaveOrArriveNeverMakeTheRateNegative() throws Exception {
        LocalActorHost host = host();
        AtomicLong clock = new AtomicLong();
        NodeTelemetry telemetry = new NodeTelemetry(host, () -> 1, fakeStats(), clock::get);
        host.install("a", CounterActor.TYPE, null);
        sendNumbers(host, "a", 1, 8);
        clock.set(SECOND);
        telemetry.sample();

        // "a" migrates away and "b" arrives with its own count starting at zero.
        host.stop("a");
        host.install("b", CounterActor.TYPE, null);
        sendNumbers(host, "b", 1, 2);
        clock.set(2 * SECOND);
        NodeTelemetry.Sample s = telemetry.sample();
        assertEquals(1, s.actorsHosted());
        assertEquals(2.0, s.messagesPerSecond(), 1e-9);

        host.stop("b");
        clock.set(3 * SECOND);
        NodeTelemetry.Sample empty = telemetry.sample();
        assertEquals(0, empty.actorsHosted());
        assertEquals(0, empty.deepestMailbox());
        assertEquals(0.0, empty.messagesPerSecond(), 1e-9);
    }

    @Test
    void reportsTheDeepestMailbox() throws Exception {
        LocalActorHost host = host();
        NodeTelemetry telemetry = new NodeTelemetry(host, () -> 0, fakeStats());
        host.install("c", CounterActor.TYPE, null);
        // Fill the mailbox faster than the actor can drain it, then read straight away.
        for (int i = 1; i <= 20_000; i++) {
            host.deliver("c", Integer.toString(i));
        }
        double deepest = telemetry.sample().deepestMailbox();
        assertTrue(deepest >= 0 && deepest <= 20_000, "got " + deepest);
        assertTrue(host.awaitIdle("c", Duration.ofSeconds(10)));
        assertEquals(0, telemetry.sample().deepestMailbox());
        host.stop("c");
    }

    /** Blocks on its first message until the test opens the gate, so its mailbox fills up. */
    static final class GateActor implements MigratableActor {
        static final CountDownLatch GATE = new CountDownLatch(1);

        @Override
        public void onMessage(String payload) {
            try {
                GATE.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public String snapshot() {
            return "";
        }

        @Override
        public void restore(String state) {
        }
    }

    @Test
    void reportsPeaksSeenBetweenSamplesNotJustTheLatestValue() throws Exception {
        LocalActorHost host = new LocalActorHost(Map.of("gate", GateActor::new));
        AtomicReference<Double> load = new AtomicReference<>(0.9);
        Path meminfo = Files.createTempFile("meminfo", ".txt");
        Files.writeString(meminfo, "MemTotal: 1000 kB\nMemAvailable: 600 kB\n");
        meminfo.toFile().deleteOnExit();
        SystemStats stats = new SystemStats(Path.of("/no/such/file"), meminfo, load::get);
        NodeTelemetry telemetry = new NodeTelemetry(host, () -> 0, stats);

        host.install("g", "gate", null);
        for (int i = 0; i < 51; i++) {
            host.deliver("g", "m" + i);
        }
        Thread.sleep(100);
        telemetry.observe();                  // queue is full and CPU is high right now
        GateActor.GATE.countDown();            // then the queue drains and CPU drops
        assertTrue(host.awaitIdle("g", Duration.ofSeconds(5)));
        load.set(0.1);

        NodeTelemetry.Sample peak = telemetry.sample();
        assertTrue(peak.deepestMailbox() >= 40, "the spike is kept: " + peak.deepestMailbox());
        assertEquals(90.0, peak.cpuLoadPercent(), 1e-9);

        NodeTelemetry.Sample next = telemetry.sample();
        assertEquals(0, next.deepestMailbox(), "a new window starts after each sample");
        assertEquals(10.0, next.cpuLoadPercent(), 1e-9);
        host.stop("g");
    }
}
