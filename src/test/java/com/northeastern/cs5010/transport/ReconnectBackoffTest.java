package com.northeastern.cs5010.transport;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Reconnection with exponential backoff (Phase 1 SRS, Section 8.1: "reconnection with backoff"). */
class ReconnectBackoffTest {

    private final AtomicLong now = new AtomicLong(1_000_000_000L);
    private final ReconnectBackoff backoff = new ReconnectBackoff(now::get);

    private void advanceMillis(long ms) {
        now.addAndGet(ms * 1_000_000);
    }

    @Test
    void delayDoublesFromOneHundredMillisAndIsCappedAtTwoSeconds() {
        assertEquals(0, ReconnectBackoff.delayMillis(0));
        assertEquals(100, ReconnectBackoff.delayMillis(1));
        assertEquals(200, ReconnectBackoff.delayMillis(2));
        assertEquals(400, ReconnectBackoff.delayMillis(3));
        assertEquals(800, ReconnectBackoff.delayMillis(4));
        assertEquals(1600, ReconnectBackoff.delayMillis(5));
        assertEquals(2000, ReconnectBackoff.delayMillis(6));
        assertEquals(2000, ReconnectBackoff.delayMillis(1000));
    }

    @Test
    void aNewDestinationIsAllowedImmediately() throws Exception {
        backoff.checkAllowed("10.0.0.1:9100");
        assertEquals(0, backoff.failures("10.0.0.1:9100"));
    }

    @Test
    void afterAFailureTheNextAttemptWaitsForTheDelay() throws Exception {
        backoff.failed("peer");
        assertThrows(ReconnectBackoff.BackingOffException.class, () -> backoff.checkAllowed("peer"));
        advanceMillis(99);
        assertThrows(ReconnectBackoff.BackingOffException.class, () -> backoff.checkAllowed("peer"));
        advanceMillis(1);
        backoff.checkAllowed("peer");
    }

    @Test
    void eachFurtherFailureDoublesTheWait() throws Exception {
        backoff.failed("peer");
        advanceMillis(100);
        backoff.failed("peer");
        assertEquals(2, backoff.failures("peer"));
        advanceMillis(199);
        assertThrows(ReconnectBackoff.BackingOffException.class, () -> backoff.checkAllowed("peer"));
        advanceMillis(1);
        backoff.checkAllowed("peer");
    }

    @Test
    void successResetsTheSchedule() throws Exception {
        for (int i = 0; i < 5; i++) {
            backoff.failed("peer");
        }
        backoff.succeeded("peer");
        assertEquals(0, backoff.failures("peer"));
        backoff.checkAllowed("peer");
        backoff.failed("peer");
        advanceMillis(100);
        backoff.checkAllowed("peer");
    }

    @Test
    void destinationsBackOffIndependently() throws Exception {
        backoff.failed("down");
        assertThrows(ReconnectBackoff.BackingOffException.class, () -> backoff.checkAllowed("down"));
        backoff.checkAllowed("up");
    }

    @Test
    void tcpTransportBacksOffFromAPeerThatIsDownThenReconnectsWhenItIsBack() throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort(); // free port, nothing listening once closed
        }
        String peer = "127.0.0.1:" + port;
        TCPTransport sender = new TCPTransport("sender", 0);
        TCPTransport receiver = new TCPTransport("receiver", port);
        try {
            sender.start();
            IOException first = assertThrows(IOException.class, () -> sender.send(peer, "hello"));
            assertFalse(first instanceof ReconnectBackoff.BackingOffException, "first attempt really connects");
            IOException second = assertThrows(IOException.class, () -> sender.send(peer, "hello"));
            assertTrue(second instanceof ReconnectBackoff.BackingOffException, "second attempt is refused at once");

            receiver.start();
            long deadline = System.currentTimeMillis() + 5_000;
            boolean sent = false;
            while (!sent && System.currentTimeMillis() < deadline) {
                try {
                    sender.send(peer, "hello");
                    sent = true;
                } catch (IOException e) {
                    Thread.sleep(20);
                }
            }
            assertTrue(sent, "sender reconnects once the peer is back");
            assertEquals("hello", receiver.receive("sender", 5_000));
        } finally {
            sender.close();
            receiver.close();
        }
    }
}
