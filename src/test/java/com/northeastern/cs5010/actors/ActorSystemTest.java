package com.northeastern.cs5010.actors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for ActorSystem and actor lifecycle. Every test checks what the actor
 * actually processed: the exact messages, their order, the mailbox depth
 * while the actor is busy, and dead letters after it stops.
 */
public class ActorSystemTest {
    /** Every payload a RecordingActor processed, in the order it processed them. */
    static final List<Object> RECEIVED = new CopyOnWriteArrayList<>();
    /** Opened by GateActor when it starts processing its first message. */
    static volatile CountDownLatch entered;
    /** GateActor waits on this before finishing its first message. */
    static volatile CountDownLatch release;

    private ActorSystem system;
    private ActorRef sender;

    @BeforeEach
    public void setup() {
        RECEIVED.clear();
        entered = new CountDownLatch(1);
        release = new CountDownLatch(1);
        system = new ActorSystem("test-node");
        sender = new ActorRef("sender", "test-node");
    }

    @AfterEach
    public void tearDown() {
        release.countDown(); // never leave a gate actor blocked
        system.shutdown();
    }

    @Test
    public void testActorCreation() throws Exception {
        ActorRef ref = system.actorOf(RecordingActor.class, "test-actor");
        assertNotNull(ref);
        assertEquals("test-actor", ref.getPath());
        assertEquals("test-node", ref.getLocation());
        assertTrue(system.isAlive(ref));
        assertEquals(0, system.processedCount(ref));
    }

    @Test
    public void testSendMessageIsProcessed() throws Exception {
        ActorRef ref = system.actorOf(RecordingActor.class, "test-actor");

        system.send(ref, new Message(sender, ref, "hello"));

        await(() -> system.processedCount(ref) == 1, "the message to be processed");
        assertEquals(List.of("hello"), RECEIVED);
        assertEquals(0, system.getMailboxDepth(ref));
        assertEquals(0, system.deadLetterCount());
    }

    @Test
    public void testMultipleMessagesAreProcessedInOrder() throws Exception {
        ActorRef ref = system.actorOf(RecordingActor.class, "test-actor");
        int n = 1_000;
        List<Object> expected = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            system.send(ref, new Message(sender, ref, i));
            expected.add(i);
        }

        await(() -> system.processedCount(ref) == n, "all " + n + " messages to be processed");
        assertEquals(expected, RECEIVED, "messages must be processed exactly once, in send order");
        assertEquals(0, system.getMailboxDepth(ref));
    }

    @Test
    public void testEachSenderKeepsItsOrderWhenSendersRunConcurrently() throws Exception {
        ActorRef ref = system.actorOf(RecordingActor.class, "test-actor");
        int senders = 4;
        int perSender = 250;
        List<Thread> threads = new ArrayList<>();
        for (int s = 0; s < senders; s++) {
            int id = s;
            threads.add(Thread.ofPlatform().start(() -> {
                ActorRef from = new ActorRef("sender-" + id, "test-node");
                try {
                    for (int i = 0; i < perSender; i++) {
                        system.send(ref, new Message(from, ref, id + ":" + i));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        for (Thread t : threads) {
            t.join();
        }

        int total = senders * perSender;
        await(() -> system.processedCount(ref) == total, "all " + total + " messages to be processed");
        assertEquals(total, RECEIVED.size());
        int[] next = new int[senders];
        for (Object payload : RECEIVED) {
            String[] parts = ((String) payload).split(":");
            int id = Integer.parseInt(parts[0]);
            int seq = Integer.parseInt(parts[1]);
            assertEquals(next[id], seq, "sender " + id + " out of order");
            next[id]++;
        }
        for (int s = 0; s < senders; s++) {
            assertEquals(perSender, next[s], "sender " + s + " lost messages");
        }
    }

    @Test
    public void testMailboxDepthWhileActorIsBusy() throws Exception {
        ActorRef ref = system.actorOf(GateActor.class, "gate-actor");

        system.send(ref, new Message(sender, ref, "first"));
        assertTrue(entered.await(5, TimeUnit.SECONDS), "actor never started the first message");
        // The first message has left the mailbox and is being processed; these three wait behind it.
        for (int i = 0; i < 3; i++) {
            system.send(ref, new Message(sender, ref, "queued-" + i));
        }
        assertEquals(3, system.getMailboxDepth(ref));
        assertEquals(0, system.processedCount(ref));

        release.countDown();

        await(() -> system.processedCount(ref) == 4, "all 4 messages to be processed");
        assertEquals(0, system.getMailboxDepth(ref));
        assertEquals(List.of("first", "queued-0", "queued-1", "queued-2"), RECEIVED);
    }

    @Test
    public void testMessagesToStoppedActorAreDeadLetters() throws Exception {
        ActorRef ref = system.actorOf(RecordingActor.class, "test-actor");
        system.send(ref, new Message(sender, ref, "before-stop"));
        await(() -> system.processedCount(ref) == 1, "the first message to be processed");

        system.stop(ref);
        assertFalse(system.isAlive(ref));
        long before = system.deadLetterCount();
        for (int i = 0; i < 5; i++) {
            system.send(ref, new Message(sender, ref, "after-stop-" + i));
        }

        assertEquals(before + 5, system.deadLetterCount());
        assertEquals(List.of("before-stop"), RECEIVED, "a stopped actor must not process anything");
    }

    @Test
    public void testMessageToUnknownLocalActorIsDeadLetter() throws Exception {
        ActorRef nobody = new ActorRef("nobody", "test-node");

        system.send(nobody, new Message(sender, nobody, "lost"));

        assertEquals(1, system.deadLetterCount());
        assertEquals(0, system.getMailboxDepth(nobody));
    }

    private static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("timed out waiting for " + what);
            }
            Thread.sleep(2);
        }
    }

    /** Records every payload it processes. */
    public static class RecordingActor extends Actor {
        @Override
        public void receive(Message message) {
            RECEIVED.add(message.getPayload());
        }
    }

    /** Records payloads, but holds its first message until the test releases it. */
    public static class GateActor extends Actor {
        private boolean first = true;

        @Override
        public void receive(Message message) {
            if (first) {
                first = false;
                entered.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            RECEIVED.add(message.getPayload());
        }
    }
}
