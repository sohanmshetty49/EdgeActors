package com.northeastern.cs5010.telemetry;

import static org.junit.jupiter.api.Assertions.*;

import com.northeastern.cs5010.migration.CounterActor;
import com.northeastern.cs5010.migration.LocalActorHost;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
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
}
