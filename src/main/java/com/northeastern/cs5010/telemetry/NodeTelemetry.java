package com.northeastern.cs5010.telemetry;

import com.northeastern.cs5010.migration.LocalActorHost;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Takes one reading of a node: the machine's health plus what its actors are
 * doing. Each call to {@link #sample()} returns the eight values that go to
 * the eight ThingSpeak fields.
 *
 * <p>Messages per second is worked out from the change in each actor's
 * processed count since the previous sample. An actor that arrived since then
 * counts from zero, and an actor that moved away simply drops out, so a
 * migration never shows up as a negative rate.
 */
public final class NodeTelemetry {

    /**
     * One reading. A NaN value means "not known on this machine" and is left
     * out of the upload.
     *
     * @param cpuTemperatureCelsius field 1
     * @param cpuLoadPercent field 2
     * @param memoryUsedPercent field 3
     * @param healthCode field 4: 0 OK, 1 warm, 2 hot
     * @param deepestMailbox field 5: largest mailbox depth among the actors here
     * @param actorsHosted field 6: actors running on this node
     * @param migrationsCommitted field 7: migrations this node has committed
     * @param messagesPerSecond field 8: messages processed per second since the last reading
     */
    public record Sample(double cpuTemperatureCelsius, double cpuLoadPercent, double memoryUsedPercent,
                         double healthCode, double deepestMailbox, double actorsHosted,
                         double migrationsCommitted, double messagesPerSecond) {

        /** The values in ThingSpeak field order, field1 first. */
        public double[] fields() {
            return new double[] {cpuTemperatureCelsius, cpuLoadPercent, memoryUsedPercent, healthCode,
                deepestMailbox, actorsHosted, migrationsCommitted, messagesPerSecond};
        }
    }

    private final LocalActorHost host;
    private final LongSupplier migrationsCommitted;
    private final SystemStats system;
    private final LongSupplier nanos;
    private final Map<String, Long> lastProcessed = new HashMap<>();
    private long lastNanos;

    /** migrationsCommitted is usually {@code manager::commitCount}. */
    public NodeTelemetry(LocalActorHost host, LongSupplier migrationsCommitted, SystemStats system) {
        this(host, migrationsCommitted, system, System::nanoTime);
    }

    /** Tests pass a fake clock. */
    NodeTelemetry(LocalActorHost host, LongSupplier migrationsCommitted, SystemStats system, LongSupplier nanos) {
        this.host = Objects.requireNonNull(host, "host");
        this.migrationsCommitted = Objects.requireNonNull(migrationsCommitted, "migrationsCommitted");
        this.system = Objects.requireNonNull(system, "system");
        this.nanos = Objects.requireNonNull(nanos, "nanos");
        this.lastNanos = nanos.getAsLong();
    }

    /** Reads everything once. */
    public synchronized Sample sample() {
        Map<String, Integer> depths = host.mailboxDepths();
        int deepest = 0;
        for (int depth : depths.values()) {
            deepest = Math.max(deepest, depth);
        }

        long handled = 0;
        Map<String, Long> current = new HashMap<>();
        for (String actorId : depths.keySet()) {
            long processed;
            try {
                processed = host.metrics(actorId).processed();
            } catch (IllegalArgumentException movedAway) {
                // The actor left between the two reads; it counts in the next node's numbers.
                continue;
            }
            current.put(actorId, processed);
            handled += Math.max(0, processed - lastProcessed.getOrDefault(actorId, 0L));
        }
        lastProcessed.clear();
        lastProcessed.putAll(current);

        long now = nanos.getAsLong();
        double seconds = (now - lastNanos) / 1e9;
        lastNanos = now;
        double rate = seconds > 0 ? handled / seconds : 0;

        double temperature = system.cpuTemperatureCelsius();
        return new Sample(temperature, system.cpuLoadPercent(), system.memoryUsedPercent(),
            SystemStats.healthCode(temperature), deepest, current.size(),
            migrationsCommitted.getAsLong(), rate);
    }
}
