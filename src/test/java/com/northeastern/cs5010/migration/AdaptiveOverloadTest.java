package com.northeastern.cs5010.migration;

import static org.junit.jupiter.api.Assertions.*;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** The adaptive overload rule: a growing queue that holds more work than this node's normal. */
class AdaptiveOverloadTest {

    private static final long HALF_SECOND = 500_000_000L;

    /** One actor "a" whose depth and processed count the test sets before each check. */
    private static final class Feed {
        final AdaptiveOverload rule = new AdaptiveOverload(AdaptiveOverload.Settings.defaults());
        final Map<String, Long> processed = new HashMap<>();
        long now;

        Optional<AdaptiveOverload.Overload> check(int depth, long done) {
            processed.put("a", done);
            Optional<AdaptiveOverload.Overload> result = rule.observe(Map.of("a", depth), processed::get, now);
            now += HALF_SECOND;
            return result;
        }
    }

    @Test
    void steadyQueueIsNeverOverloaded() {
        Feed f = new Feed();
        for (int i = 0; i < 30; i++) {
            assertTrue(f.check(5_000, i * 1_000L).isEmpty());
        }
    }

    @Test
    void queueThatKeepsGrowingWithSecondsOfWorkIsOverloaded() {
        Feed f = new Feed();
        // 200 messages a second get done while the queue grows by 100 every half second.
        assertTrue(f.check(100, 0).isEmpty());
        assertTrue(f.check(200, 100).isEmpty());
        assertTrue(f.check(300, 200).isEmpty());
        assertTrue(f.check(400, 300).isEmpty());
        AdaptiveOverload.Overload o = f.check(500, 400).orElseThrow();
        assertEquals("a", o.actorId());
        assertTrue(o.reason().startsWith("queue of a grew for 4 checks and holds 2.50 s of work"), o.reason());
    }

    @Test
    void growingQueueThatClearsFastIsNotOverloaded() {
        Feed f = new Feed();
        // A million messages a second: even a growing queue holds only milliseconds of work.
        for (int i = 0; i < 10; i++) {
            assertTrue(f.check(10 * (i + 1), i * 500_000L).isEmpty());
        }
    }

    @Test
    void stuckActorWithGrowingQueueIsOverloaded() {
        Feed f = new Feed();
        for (int i = 1; i <= 4; i++) {
            assertTrue(f.check(10 * i, 0).isEmpty());
        }
        AdaptiveOverload.Overload o = f.check(50, 0).orElseThrow();
        assertTrue(o.reason().contains("work it is not getting through"), o.reason());
    }

    @Test
    void learnsThisNodesNormalAndRaisesTheLimit() {
        Feed f = new Feed();
        assertEquals(0.5, f.rule.limitSeconds(), 1e-9, "only the floor before warming up");
        // A steady 1000 messages queued at 1000 a second: one second of work is normal here.
        long done = 0;
        for (int i = 0; i < 40; i++) {
            assertTrue(f.check(1_000, done).isEmpty());
            done += 500;
        }
        assertTrue(f.rule.calmChecks() >= 20);
        assertEquals(1.0, f.rule.normalSeconds(), 0.05);
        assertEquals(2.0, f.rule.limitSeconds(), 0.1, "twice the learned normal");

        // Growing, but still about one second of work: normal for this node, so no migration.
        for (int i = 1; i <= 6; i++) {
            assertTrue(f.check(1_000 + i, done).isEmpty());
            done += 500;
        }
        // Growing to several seconds of work: well above normal.
        Optional<AdaptiveOverload.Overload> o = Optional.empty();
        for (int i = 1; i <= 6 && o.isEmpty(); i++) {
            o = f.check(1_000 + 1_000 * i, done);
            done += 500;
        }
        assertTrue(o.isPresent());
        assertTrue(o.get().reason().contains("normal 1."), o.get().reason());
    }

    @Test
    void actorsThatLeaveAreSkippedAndForgotten() {
        AdaptiveOverload rule = new AdaptiveOverload(AdaptiveOverload.Settings.defaults());
        assertTrue(rule.observe(Map.of("gone", 10), id -> {
            throw new IllegalArgumentException("no actor " + id);
        }, 0).isEmpty());
        assertTrue(rule.observe(Map.of(), id -> 0L, HALF_SECOND).isEmpty());
        assertEquals(0, rule.calmChecks(), "nothing calm was seen, so nothing was learned");
    }

    @Test
    void backlogIsQueuedWorkAtTheMeasuredSpeed() {
        assertEquals(0, AdaptiveOverload.backlogSeconds(0, 0));
        assertEquals(2.0, AdaptiveOverload.backlogSeconds(200, 100), 1e-9);
        assertTrue(Double.isInfinite(AdaptiveOverload.backlogSeconds(5, 0)));
    }

    @Test
    void settingsAreChecked() {
        assertThrows(IllegalArgumentException.class, () -> new AdaptiveOverload.Settings(0, 0.5, 3, 20));
        assertThrows(IllegalArgumentException.class, () -> new AdaptiveOverload.Settings(4, 0, 3, 20));
        assertThrows(IllegalArgumentException.class, () -> new AdaptiveOverload.Settings(4, 0.5, -1, 20));
        assertThrows(IllegalArgumentException.class, () -> new AdaptiveOverload.Settings(4, 0.5, 3, -1));
        assertThrows(NullPointerException.class, () -> new AdaptiveOverload(null));
        AdaptiveOverload rule = new AdaptiveOverload(new AdaptiveOverload.Settings(2, 0.25, 2.5, 0));
        assertEquals(2, rule.settings().growthChecks());
        assertTrue(rule.describe().contains("2 checks"), rule.describe());
        assertTrue(rule.describe().contains("2.5 standard deviations"), rule.describe());
        assertTrue(rule.describe().contains("0.25 s"), rule.describe());
    }
}
