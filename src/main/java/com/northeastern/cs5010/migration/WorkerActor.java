package com.northeastern.cs5010.migration;

/**
 * An actor that does real work for every message, standing in for edge jobs
 * such as processing a sensor reading. The counter actor is so cheap that a
 * Raspberry Pi never falls behind it; this one takes a fixed amount of
 * computation per message (about a millisecond on a Pi 4, less on a faster
 * machine), so a steady stream of messages can genuinely overload a small
 * node while a bigger one keeps up.
 *
 * <p>It also counts and sums the numbered messages exactly like
 * {@link CounterActor}, so the no loss, no duplication and order checks work
 * the same way after a migration.
 */
public final class WorkerActor implements MigratableActor {

    public static final String TYPE = "worker";

    /** Rounds of work per message: about 1 ms on a Raspberry Pi 4. */
    static final int DEFAULT_ROUNDS = 200_000;

    private final CounterActor counter = new CounterActor();
    private final int rounds;
    private long checksum;

    public WorkerActor() {
        this(DEFAULT_ROUNDS);
    }

    WorkerActor(int rounds) {
        if (rounds < 0) {
            throw new IllegalArgumentException("rounds must not be negative");
        }
        this.rounds = rounds;
    }

    @Override
    public void onMessage(String payload) {
        checksum ^= work(payload.hashCode(), rounds);
        counter.onMessage(payload);
    }

    /** A fixed amount of CPU work whose result is kept, so the JIT cannot skip it. */
    static long work(long seed, int rounds) {
        long x = seed | 1;
        for (int i = 0; i < rounds; i++) {
            x ^= x << 13;
            x ^= x >>> 7;
            x ^= x << 17;
        }
        return x;
    }

    /** The counter state travels with the actor; the checksum is only there to keep the work real. */
    @Override
    public String snapshot() {
        return counter.snapshot();
    }

    @Override
    public void restore(String state) {
        counter.restore(state);
    }

    public long count() {
        return counter.count();
    }

    long checksum() {
        return checksum;
    }
}
