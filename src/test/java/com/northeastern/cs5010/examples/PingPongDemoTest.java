package com.northeastern.cs5010.examples;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * The two node ping-pong demo: messages flow from one ActorSystem to another
 * through the location registry and a transport, and every reply comes back
 * exactly once and in order.
 */
class PingPongDemoTest {

    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private final PrintStream out = new PrintStream(bytes, true, StandardCharsets.UTF_8);

    private String output() {
        return bytes.toString(StandardCharsets.UTF_8);
    }

    private static String unique(String base) {
        return base + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private static long lines(String text, String fragment) {
        return text.lines().filter(l -> l.contains(fragment)).count();
    }

    private void checkRun(boolean tcp, int count) throws Exception {
        String edge = unique("edge");
        String cloud = unique("cloud");

        PingPongDemo.Result result = PingPongDemo.run(edge, cloud, tcp, count, out);

        assertTrue(result.ok(), output());
        assertEquals(count, result.sent());
        assertEquals(count, result.pongs().size());
        for (int i = 0; i < count; i++) {
            assertEquals("pong-" + (i + 1), result.pongs().get(i));
        }
        // Every ping crossed the network once each way.
        assertEquals(count, result.edgeSent());
        assertEquals(count, result.cloudReceived());
        assertEquals(count, result.cloudSent());
        assertEquals(count, result.edgeReceived());
        assertEquals(0, result.deadLetters());

        String text = output();
        assertTrue(text.contains("Registry on " + edge + ": pong runs on " + cloud), text);
        assertEquals(count, lines(text, edge + "/ping  sends ping-"));
        assertEquals(count, lines(text, cloud + "/pong  received ping-"));
        assertEquals(count, lines(text, edge + "/ping  received pong-"));
        assertTrue(text.contains("received ping-1 from " + edge + "/ping, replying pong-1"), text);
        assertTrue(text.contains("received pong-1 from " + cloud + "/pong"), text);
        assertTrue(text.contains(count + " pings sent, " + count + " pongs received, in order: yes"), text);
    }

    @Test
    void messagesFlowBothWaysOverLocalTransport() throws Exception {
        checkRun(false, 20);
        assertTrue(output().contains("LocalTransport (in memory)"));
    }

    @Test
    void messagesFlowBothWaysOverTcp() throws Exception {
        checkRun(true, 20);
        assertTrue(output().contains("over TCP (127.0.0.1:"));
    }

    @Test
    void manyPingsStayInOrder() throws Exception {
        checkRun(false, 500);
    }

    @Test
    void resultIsNotOkWhenAPongIsMissingOrOutOfOrder() {
        assertTrue(new PingPongDemo.Result(2, java.util.List.of("pong-1", "pong-2"), 2, 2, 2, 2, 0, 1).ok());
        assertFalse(new PingPongDemo.Result(2, java.util.List.of("pong-1"), 2, 2, 1, 1, 0, 1).ok());
        assertFalse(new PingPongDemo.Result(2, java.util.List.of("pong-2", "pong-1"), 2, 2, 2, 2, 0, 1).ok());
        assertFalse(new PingPongDemo.Result(2, java.util.List.of("pong-1", "pong-2"), 2, 2, 2, 2, 1, 1).ok());
    }

    @Test
    void commandLineRunsTheDemo() throws Exception {
        assertEquals(0, PingPongDemo.run(new String[] {"--count", "3"}, out));
        String text = output();
        assertTrue(text.contains("Two nodes: edge and cloud over LocalTransport"), text);
        assertTrue(text.contains("3 pings sent, 3 pongs received, in order: yes"), text);
    }

    @Test
    void commandLineRejectsBadArguments() throws Exception {
        assertEquals(2, PingPongDemo.run(new String[] {"--count"}, out));
        assertEquals(2, PingPongDemo.run(new String[] {"--count", "0"}, out));
        assertEquals(2, PingPongDemo.run(new String[] {"--count", "abc"}, out));
        assertEquals(2, PingPongDemo.run(new String[] {"--udp"}, out));
        assertTrue(output().contains("usage: PingPongDemo [--tcp] [--count N]"));
        assertThrows(IllegalArgumentException.class,
            () -> PingPongDemo.run("e", "c", false, 0, out));
    }
}
