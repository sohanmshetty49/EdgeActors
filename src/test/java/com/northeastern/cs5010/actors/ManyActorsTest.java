package com.northeastern.cs5010.actors;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Phase 2 feedback: "ActorSystem uses a fixed pool of 10 threads and each
 * runner blocks on take(), so an 11th actor would never run."
 *
 * <p>Every actor now runs on its own virtual thread. These tests would hang
 * with any fixed pool smaller than the number of actors waiting at once.
 */
class ManyActorsTest {

    /** Counts actors that are inside receive, then holds them there until the gate opens. */
    static volatile CountDownLatch entered;
    static volatile CountDownLatch gate;
    static final AtomicInteger PROCESSED = new AtomicInteger();

    /** Blocks inside receive until the gate opens, like an actor waiting on slow work. */
    public static class Blocker extends Actor {
        @Override
        public void receive(Message message) {
            entered.countDown();
            try {
                gate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            PROCESSED.incrementAndGet();
        }
    }

    /** Signals as soon as it handles a message. */
    public static class Quick extends Actor {
        static volatile CountDownLatch done;

        @Override
        public void receive(Message message) {
            done.countDown();
        }
    }

    private final ActorSystem system = new ActorSystem("many");
    private final ActorRef sender = new ActorRef("test", "many");

    @AfterEach
    void tearDown() {
        if (gate != null) {
            gate.countDown(); // never leave actors blocked
        }
        system.shutdown();
    }

    @Test
    void theEleventhActorRunsWhileTenOthersAreBusy() throws Exception {
        entered = new CountDownLatch(10);
        gate = new CountDownLatch(1);
        for (int i = 0; i < 10; i++) {
            ActorRef busy = system.actorOf(Blocker.class, "busy-" + i);
            system.send(busy, new Message(sender, busy, "work"));
        }
        assertTrue(entered.await(10, TimeUnit.SECONDS), "all 10 actors are inside receive at the same time");

        Quick.done = new CountDownLatch(1);
        ActorRef eleventh = system.actorOf(Quick.class, "eleventh");
        system.send(eleventh, new Message(sender, eleventh, "hello"));
        assertTrue(Quick.done.await(10, TimeUnit.SECONDS),
            "the 11th actor runs although 10 actors are still blocked");
        gate.countDown();
    }

    @Test
    void twoThousandActorsCanAllBeBlockedAtOnce() throws Exception {
        int n = 2_000;
        PROCESSED.set(0);
        entered = new CountDownLatch(n);
        gate = new CountDownLatch(1);
        List<ActorRef> refs = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            refs.add(system.actorOf(Blocker.class, "blocker-" + i));
        }
        for (ActorRef ref : refs) {
            system.send(ref, new Message(sender, ref, "work"));
        }
        assertTrue(entered.await(30, TimeUnit.SECONDS),
            "only " + (n - entered.getCount()) + " of " + n + " actors got to run at the same time");
        gate.countDown();
        long deadline = System.currentTimeMillis() + 30_000;
        while (PROCESSED.get() < n && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(n, PROCESSED.get(), "every actor finished its message");
        assertEquals(0, system.deadLetterCount());
    }

    @Test
    void anActorCreatedAfterHundredsOfIdleOnesStillRunsAtOnce() throws Exception {
        // 500 idle actors, each with its runner blocked in take() waiting for mail.
        for (int i = 0; i < 500; i++) {
            system.actorOf(Quick.class, "idle-" + i);
        }
        Quick.done = new CountDownLatch(1);
        ActorRef late = system.actorOf(Quick.class, "late");
        system.send(late, new Message(sender, late, "hello"));
        assertTrue(Quick.done.await(10, TimeUnit.SECONDS), "a new actor runs although 500 runners are waiting in take()");
    }
}
