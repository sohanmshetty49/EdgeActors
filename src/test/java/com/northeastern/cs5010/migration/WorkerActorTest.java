package com.northeastern.cs5010.migration;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

/** The worker does real work per message and keeps the same checkable state as the counter. */
class WorkerActorTest {

    @Test
    void countsLikeTheCounterAndTheStateSurvivesAMove() {
        WorkerActor w = new WorkerActor(10);
        for (int i = 1; i <= 5; i++) {
            w.onMessage(Integer.toString(i));
        }
        assertEquals(5, w.count());
        assertEquals("5,15,5,0", w.snapshot());
        WorkerActor moved = new WorkerActor(10);
        moved.restore(w.snapshot());
        moved.onMessage("6");
        assertEquals("6,21,6,0", moved.snapshot());
    }

    @Test
    void workIsDeterministicAndActuallyDone() {
        assertEquals(WorkerActor.work(42, 1_000), WorkerActor.work(42, 1_000));
        assertNotEquals(WorkerActor.work(42, 1_000), WorkerActor.work(44, 1_000));
        WorkerActor w = new WorkerActor(1_000);
        w.onMessage("1");
        assertNotEquals(0, w.checksum(), "the result of the work is kept");
    }

    @Test
    void moreRoundsTakeLonger() {
        WorkerActor light = new WorkerActor(0);
        WorkerActor heavy = new WorkerActor(2_000_000);
        for (int i = 0; i < 3; i++) {
            light.onMessage("warm");
            heavy.onMessage("warm");
        }
        long t0 = System.nanoTime();
        light.onMessage("1");
        long lightNanos = System.nanoTime() - t0;
        t0 = System.nanoTime();
        heavy.onMessage("1");
        long heavyNanos = System.nanoTime() - t0;
        assertTrue(heavyNanos > lightNanos, "heavy " + heavyNanos + " ns vs light " + lightNanos + " ns");
    }

    @Test
    void defaultsAndValidation() {
        assertEquals("worker", WorkerActor.TYPE);
        assertEquals(WorkerActor.DEFAULT_ROUNDS, 200_000);
        assertEquals(0, new WorkerActor().count());
        assertThrows(IllegalArgumentException.class, () -> new WorkerActor(-1));
    }
}
