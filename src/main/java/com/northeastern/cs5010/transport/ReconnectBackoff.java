package com.northeastern.cs5010.transport;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * Exponential backoff for outbound connections, one schedule per destination.
 *
 * <p>When connecting to a peer fails, the next attempt to that peer is not made
 * before a delay that doubles with each further failure: 100 ms, 200 ms,
 * 400 ms, up to 2 s. A send during that delay fails at once with
 * {@link BackingOffException} instead of opening a socket, so callers that retry
 * (the migration outbox retries every 100 ms) do not hammer a peer that is down.
 * One successful connection resets the schedule. A connection that breaks while
 * writing does not count: the next send reconnects straight away.
 */
public final class ReconnectBackoff {

    /** Thrown when a send is refused because the destination is still backing off. */
    public static final class BackingOffException extends IOException {
        public BackingOffException(String destination, long waitMillis) {
            super("not connecting to " + destination + " for another " + waitMillis
                + " ms after a failed connection");
        }
    }

    public static final long INITIAL_DELAY_MILLIS = 100;
    public static final long MAX_DELAY_MILLIS = 2_000;

    private record State(int failures, long nextAttemptNanos) {
    }

    private final Map<String, State> states = new ConcurrentHashMap<>();
    private final LongSupplier nanoClock;

    public ReconnectBackoff() {
        this(System::nanoTime);
    }

    /** For tests: a clock that returns nanoseconds. */
    public ReconnectBackoff(LongSupplier nanoClock) {
        this.nanoClock = nanoClock;
    }

    /** Throws if {@code destination} failed recently and its delay has not passed yet. */
    public void checkAllowed(String destination) throws BackingOffException {
        State s = states.get(destination);
        if (s == null) {
            return;
        }
        long waitNanos = s.nextAttemptNanos() - nanoClock.getAsLong();
        if (waitNanos > 0) {
            throw new BackingOffException(destination, Math.max(1, waitNanos / 1_000_000));
        }
    }

    /** Records a failed connection attempt and schedules the next allowed one. */
    public void failed(String destination) {
        states.compute(destination, (d, old) -> {
            int failures = old == null ? 1 : old.failures() + 1;
            long delay = delayMillis(failures);
            return new State(failures, nanoClock.getAsLong() + delay * 1_000_000);
        });
    }

    /** Records a successful connection: the next failure starts from the first delay again. */
    public void succeeded(String destination) {
        states.remove(destination);
    }

    /** Consecutive failed connection attempts to {@code destination}. */
    public int failures(String destination) {
        State s = states.get(destination);
        return s == null ? 0 : s.failures();
    }

    /** Delay after the given number of consecutive failures: 100, 200, 400 ... capped at 2000 ms. */
    public static long delayMillis(int failures) {
        if (failures <= 0) {
            return 0;
        }
        int shift = Math.min(failures - 1, 20);
        return Math.min(MAX_DELAY_MILLIS, INITIAL_DELAY_MILLIS << shift);
    }
}
