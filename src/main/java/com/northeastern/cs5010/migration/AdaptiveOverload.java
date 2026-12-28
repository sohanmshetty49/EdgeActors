package com.northeastern.cs5010.migration;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.ToLongFunction;

/**
 * Decides when a node is overloaded without a fixed mailbox number, so the
 * same rule fits a Raspberry Pi and a laptop.
 *
 * <p>An actor counts as overloaded when both hold:
 * <ol>
 *   <li>its queue has grown at every check for a while, meaning messages
 *       arrive faster than this machine can process them; and</li>
 *   <li>its backlog, in seconds of work at the speed this machine has actually
 *       been processing that actor's messages, is well above this node's
 *       normal backlog: more than twice the learned average and above the
 *       average plus three standard deviations, and never below a small
 *       floor.</li>
 * </ol>
 *
 * <p>The normal backlog is learned while the node runs, from the checks where
 * nothing is overloaded, so a fast machine ends up with a higher limit than a
 * slow one. Until enough calm checks have been seen only the floor applies.
 */
public final class AdaptiveOverload {

    /**
     * Tuning for the rule.
     *
     * @param growthChecks how many checks in a row the queue must grow
     * @param floorSeconds the backlog limit never drops below this
     * @param sigmas how many standard deviations above normal counts as overloaded
     * @param warmupChecks calm checks to see before the learned normal is trusted
     */
    public record Settings(int growthChecks, double floorSeconds, double sigmas, int warmupChecks) {
        public Settings {
            if (growthChecks < 1) {
                throw new IllegalArgumentException("growthChecks must be at least 1");
            }
            if (!(floorSeconds > 0)) {
                throw new IllegalArgumentException("floorSeconds must be positive");
            }
            if (!(sigmas >= 0)) {
                throw new IllegalArgumentException("sigmas must not be negative");
            }
            if (warmupChecks < 0) {
                throw new IllegalArgumentException("warmupChecks must not be negative");
            }
        }

        /** Growing for 4 checks (2 s at the usual 500 ms), at least 0.5 s of work, 3 sigmas, 20 calm checks. */
        public static Settings defaults() {
            return new Settings(4, 0.5, 3, 20);
        }
    }

    /** An actor this rule considers overloaded, and why. */
    public record Overload(String actorId, String reason) {
    }

    /** What the rule has learned about one actor. */
    private static final class Track {
        int lastDepth;
        long lastProcessed;
        long lastNanos;
        int growth;
        double rate;   // messages per second, smoothed; 0 until measured
    }

    /** Weight of the newest measurement in the smoothed rate and the learned normal. */
    private static final double RATE_WEIGHT = 0.3;
    private static final double NORMAL_WEIGHT = 0.05;

    /** Overloaded means at least this many times the normal backlog, however steady the normal is. */
    static final double MIN_RATIO = 2.0;

    private final Settings settings;
    private final Map<String, Track> tracks = new HashMap<>();
    private double normalMean;
    private double normalVariance;
    private long calmChecks;

    public AdaptiveOverload(Settings settings) {
        this.settings = Objects.requireNonNull(settings, "settings");
    }

    public Settings settings() {
        return settings;
    }

    /**
     * Looks at every actor once. depths is the mailbox depth per actor,
     * processed gives each actor's processed message count (it may throw
     * IllegalArgumentException for an actor that has just left), and now is
     * a nanosecond clock.
     */
    public synchronized Optional<Overload> observe(Map<String, Integer> depths, ToLongFunction<String> processed,
                                                   long now) {
        tracks.keySet().retainAll(depths.keySet());
        double limit = limitSeconds();
        String worst = null;
        double worstBacklog = -1;
        int worstGrowth = 0;
        double calmBacklog = 0;
        boolean sawCalm = false;
        for (Map.Entry<String, Integer> e : depths.entrySet()) {
            String id = e.getKey();
            int depth = e.getValue();
            long count;
            try {
                count = processed.applyAsLong(id);
            } catch (IllegalArgumentException left) {
                tracks.remove(id);
                continue;
            }
            Track t = tracks.get(id);
            if (t == null) {
                t = new Track();
                t.lastDepth = depth;
                t.lastProcessed = count;
                t.lastNanos = now;
                tracks.put(id, t);
                continue;
            }
            double seconds = (now - t.lastNanos) / 1e9;
            long served = Math.max(0, count - t.lastProcessed);
            if (seconds > 0 && served > 0) {
                double sample = served / seconds;
                t.rate = t.rate == 0 ? sample : RATE_WEIGHT * sample + (1 - RATE_WEIGHT) * t.rate;
            }
            t.growth = depth > t.lastDepth ? t.growth + 1 : 0;
            t.lastDepth = depth;
            t.lastProcessed = count;
            t.lastNanos = now;

            double backlog = backlogSeconds(depth, t.rate);
            if (t.growth >= settings.growthChecks() && backlog > limit) {
                if (backlog > worstBacklog) {
                    worst = id;
                    worstBacklog = backlog;
                    worstGrowth = t.growth;
                }
            } else if (t.growth == 0 && Double.isFinite(backlog)) {
                // Only steady or shrinking queues teach the rule what normal looks like.
                calmBacklog = Math.max(calmBacklog, backlog);
                sawCalm = true;
            }
        }
        if (worst == null) {
            if (sawCalm) {
                learn(calmBacklog);
            }
            return Optional.empty();
        }
        String work = Double.isInfinite(worstBacklog) ? "work it is not getting through"
            : String.format(java.util.Locale.ROOT, "%.2f s of work", worstBacklog);
        String reason = String.format(java.util.Locale.ROOT,
            "queue of %s grew for %d checks and holds %s (normal %.3f s, limit %.2f s)",
            worst, worstGrowth, work, normalMean, limit);
        // The overloaded actor is about to move; forget it so a new arrival starts fresh.
        tracks.remove(worst);
        return Optional.of(new Overload(worst, reason));
    }

    /** Seconds of work queued at the rate the actor has been processed; infinite if it has not moved at all. */
    static double backlogSeconds(int depth, double rate) {
        if (depth <= 0) {
            return 0;
        }
        return rate > 0 ? depth / rate : Double.POSITIVE_INFINITY;
    }

    private void learn(double backlog) {
        calmChecks++;
        if (calmChecks == 1) {
            normalMean = backlog;
            normalVariance = 0;
            return;
        }
        double diff = backlog - normalMean;
        normalMean += NORMAL_WEIGHT * diff;
        normalVariance = (1 - NORMAL_WEIGHT) * (normalVariance + NORMAL_WEIGHT * diff * diff);
    }

    /** The backlog, in seconds, above which a growing queue counts as overloaded right now. */
    public synchronized double limitSeconds() {
        if (calmChecks < settings.warmupChecks()) {
            return settings.floorSeconds();
        }
        double learned = Math.max(MIN_RATIO * normalMean, normalMean + settings.sigmas() * Math.sqrt(normalVariance));
        return Math.max(settings.floorSeconds(), learned);
    }

    /** The learned normal backlog in seconds. */
    public synchronized double normalSeconds() {
        return normalMean;
    }

    /** How many calm checks the normal has been learned from. */
    public synchronized long calmChecks() {
        return calmChecks;
    }

    public String describe() {
        return "when a queue keeps growing for " + settings.growthChecks() + " checks and holds more than twice"
            + " this node's normal backlog and more than normal plus " + fmt(settings.sigmas())
            + " standard deviations (at least " + fmt(settings.floorSeconds()) + " s)";
    }

    private static String fmt(double v) {
        return v == Math.rint(v) ? Long.toString((long) v) : Double.toString(v);
    }
}
