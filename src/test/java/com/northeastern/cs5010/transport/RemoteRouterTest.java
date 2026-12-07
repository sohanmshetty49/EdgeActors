package com.northeastern.cs5010.transport;

import static org.junit.jupiter.api.Assertions.*;

import com.northeastern.cs5010.actors.Actor;
import com.northeastern.cs5010.actors.ActorRef;
import com.northeastern.cs5010.actors.ActorSystem;
import com.northeastern.cs5010.actors.Message;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * ActorSystems on different nodes exchanging messages through the
 * LocationRegistry and a transport: LocalTransport and real TCP.
 */
class RemoteRouterTest {

    /** What each actor received, keyed by "node/name". */
    static final Map<String, List<String>> RECEIVED = new ConcurrentHashMap<>();

    /** Records every text payload it receives. */
    public static class Recorder extends Actor {
        @Override
        public void receive(Message message) {
            RECEIVED.computeIfAbsent(getSelf().getLocation() + "/" + getSelf().getPath(),
                k -> new CopyOnWriteArrayList<>()).add((String) message.getPayload());
        }
    }

    /** Replies "pong:" plus the payload to whoever sent the message. */
    public static class Echo extends Actor {
        @Override
        public void receive(Message message) {
            try {
                system().send(message.getSender(),
                    new Message(getSelf(), message.getSender(), "pong:" + message.getPayload()));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** One node: an actor system, its registry, its transport and its router. */
    static final class Node {
        final ActorSystem system;
        final LocationRegistry registry = new LocationRegistry();
        final Transport transport;
        RemoteRouter router;

        Node(String name, Transport transport) {
            this.system = new ActorSystem(name);
            this.transport = transport;
        }

        String name() {
            return system.nodeName();
        }
    }

    private final List<Node> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (Node n : nodes) {
            if (n.router != null) {
                n.router.close();
            }
            n.system.shutdown();
            n.transport.close();
        }
        RECEIVED.clear();
    }

    private static String unique(String base) {
        return base + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    /** Two nodes over LocalTransport, routers not started yet. */
    private Node[] localPair() {
        String a = unique("rr-a");
        String b = unique("rr-b");
        Node na = new Node(a, new LocalTransport(a));
        Node nb = new Node(b, new LocalTransport(b));
        na.router = new RemoteRouter(na.system, na.transport, na.registry, Map.of(b, b));
        nb.router = new RemoteRouter(nb.system, nb.transport, nb.registry, Map.of(a, a));
        nodes.add(na);
        nodes.add(nb);
        return new Node[] {na, nb};
    }

    /** Two nodes over TCP on this machine, routers not started yet. */
    private Node[] tcpPair() throws Exception {
        String a = unique("rr-tcp-a");
        String b = unique("rr-tcp-b");
        TCPTransport ta = new TCPTransport(a, 0);
        TCPTransport tb = new TCPTransport(b, 0);
        ta.start();
        tb.start();
        Node na = new Node(a, ta);
        Node nb = new Node(b, tb);
        na.router = new RemoteRouter(na.system, ta, na.registry, Map.of(b, "127.0.0.1:" + tb.boundPort()));
        nb.router = new RemoteRouter(nb.system, tb, nb.registry, Map.of(a, "127.0.0.1:" + ta.boundPort()));
        nodes.add(na);
        nodes.add(nb);
        return new Node[] {na, nb};
    }

    private static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                fail("timed out waiting for " + what);
            }
            Thread.sleep(5);
        }
    }

    private static List<String> received(Node node, String actor) {
        return RECEIVED.getOrDefault(node.name() + "/" + actor, List.of());
    }

    /** Sends ping-1..n from a's "client" to b's "echo" and checks every pong comes back in order. */
    private void pingPong(Node a, Node b, int n) throws Exception {
        a.router.start();
        b.router.start();
        ActorRef client = a.system.actorOf(Recorder.class, "client");
        b.system.actorOf(Echo.class, "echo");
        await(() -> a.system.actorFor("echo") != null, "a to learn where echo lives");
        ActorRef echo = a.system.actorFor("echo");
        assertEquals(b.name(), echo.getLocation());
        for (int i = 1; i <= n; i++) {
            a.system.send(echo, new Message(client, echo, "ping-" + i));
        }
        await(() -> received(a, "client").size() == n, n + " pongs");
        List<String> expected = new ArrayList<>();
        for (int i = 1; i <= n; i++) {
            expected.add("pong:ping-" + i);
        }
        assertEquals(expected, received(a, "client"), "every reply arrives once and in order");
        assertEquals(n, a.router.sentCount());
        assertEquals(n, b.router.receivedCount());
        assertEquals(n, b.router.sentCount());
        assertEquals(0, a.system.deadLetterCount());
        assertEquals(0, b.system.deadLetterCount());
    }

    @Test
    void messagesFlowBetweenActorSystemsOverLocalTransport() throws Exception {
        Node[] p = localPair();
        pingPong(p[0], p[1], 1_000);
    }

    @Test
    void messagesFlowBetweenActorSystemsOverTcp() throws Exception {
        Node[] p = tcpPair();
        pingPong(p[0], p[1], 1_000);
    }

    @Test
    void registryFollowsActorsStartingAndStopping() throws Exception {
        Node[] p = localPair();
        Node a = p[0];
        Node b = p[1];
        a.router.start();
        b.router.start();
        ActorRef worker = b.system.actorOf(Recorder.class, "worker");
        assertEquals(b.name(), b.registry.getLocation("worker"), "registered on its own node at once");
        await(() -> b.name().equals(a.registry.getLocation("worker")), "a's registry to learn about worker");
        b.system.stop(worker);
        assertNull(b.registry.getLocation("worker"));
        await(() -> a.registry.getLocation("worker") == null, "a's registry to forget worker");
        assertNull(a.system.actorFor("worker"));
    }

    @Test
    void aNodeThatStartsLaterStillLearnsExistingActors() throws Exception {
        Node[] p = localPair();
        Node a = p[0];
        Node b = p[1];
        a.system.actorOf(Recorder.class, "early");
        a.router.start(); // b's router is not running yet
        b.router.start(); // its HELLO makes a announce "early" again
        await(() -> a.name().equals(b.registry.getLocation("early")), "b to learn about early");
        ActorRef early = b.system.actorFor("early");
        b.system.send(early, new Message(null, early, "hello"));
        await(() -> received(a, "early").equals(List.of("hello")), "the message to arrive");
    }

    @Test
    void localActorsAreUnaffected() throws Exception {
        Node[] p = localPair();
        Node a = p[0];
        a.router.start();
        ActorRef local = a.system.actorOf(Recorder.class, "local");
        assertSame(local, a.system.actorFor("local"));
        a.system.send(local, new Message(null, local, "x"));
        await(() -> received(a, "local").equals(List.of("x")), "local delivery");
        assertEquals(0, a.router.sentCount(), "a local message never touches the network");
        assertNull(a.system.actorFor("nobody"));
    }

    @Test
    void withoutARouterOtherNodesAreDeadLettersAsBefore() throws Exception {
        ActorSystem alone = new ActorSystem(unique("alone"));
        try {
            ActorRef far = new ActorRef("x", "elsewhere");
            alone.send(far, new Message(null, far, "lost"));
            assertEquals(1, alone.deadLetterCount());
            assertNull(alone.actorFor("x"));
        } finally {
            alone.shutdown();
        }
    }

    @Test
    void unknownNodesAndMissingActorsAreDeadLettersNotSilentLosses() throws Exception {
        Node[] p = localPair();
        Node a = p[0];
        Node b = p[1];
        a.router.start();
        b.router.start();
        ActorRef mars = new ActorRef("rover", "mars");
        a.system.send(mars, new Message(null, mars, "hello"));
        assertEquals(1, a.system.deadLetterCount(), "no route to a node a does not know");
        assertEquals(1, a.router.failedCount());

        ActorRef ghost = new ActorRef("ghost", b.name());
        a.system.send(ghost, new Message(null, ghost, "boo"));
        await(() -> b.system.deadLetterCount() == 1, "b to count a dead letter for an actor it does not run");
        assertEquals(1, a.router.sentCount());
    }

    @Test
    void aConfiguredPeerThatDoesNotExistIsReported() throws Exception {
        String a = unique("rr-solo");
        String missing = unique("rr-never-started");
        Node na = new Node(a, new LocalTransport(a));
        na.router = new RemoteRouter(na.system, na.transport, na.registry, Map.of(missing, missing));
        nodes.add(na);
        na.router.start();
        ActorRef far = new ActorRef("x", missing);
        na.system.send(far, new Message(null, far, "hello"));
        assertEquals(1, na.system.deadLetterCount());
        assertEquals(1, na.router.failedCount());
        assertEquals(0, na.router.sentCount());
    }

    @Test
    void anUnreachableTcpNodeIsReported() throws Exception {
        String a = unique("rr-tcp-solo");
        TCPTransport ta = new TCPTransport(a, 0);
        ta.start();
        Node na = new Node(a, ta);
        na.router = new RemoteRouter(na.system, ta, na.registry, Map.of("down", "127.0.0.1:1"));
        nodes.add(na);
        na.router.start();
        ActorRef far = new ActorRef("x", "down");
        na.system.send(far, new Message(null, far, "hello"));
        assertEquals(1, na.system.deadLetterCount());
        assertEquals(1, na.router.failedCount());
    }

    @Test
    void onlyTextCrossesTheNetwork() throws Exception {
        Node[] p = localPair();
        p[0].router.start();
        ActorRef far = new ActorRef("x", p[1].name());
        assertThrows(IllegalArgumentException.class,
            () -> p[0].system.send(far, new Message(null, far, 42)));
    }

    @Test
    void anyTextPayloadIsCarriedExactly() throws Exception {
        Node[] p = localPair();
        p[0].router.start();
        p[1].router.start();
        p[1].system.actorOf(Recorder.class, "inbox");
        await(() -> p[0].system.actorFor("inbox") != null, "a to learn about inbox");
        ActorRef inbox = p[0].system.actorFor("inbox");
        String tricky = "pipes | and\nnewlines, unicode é中, and empty fields ||";
        p[0].system.send(inbox, new Message(null, inbox, tricky));
        p[0].system.send(inbox, new Message(null, inbox, ""));
        await(() -> received(p[1], "inbox").size() == 2, "both payloads");
        assertEquals(List.of(tricky, ""), received(p[1], "inbox"));
    }

    @Test
    void malformedFramesAreIgnored() throws Exception {
        Node[] p = localPair();
        Node b = p[1];
        b.router.start();
        b.router.onFrame("not an EdgeActors frame");
        b.router.onFrame("EA-ACTOR-1|MSG|!!|!!|!!|!!|!!");
        b.router.onFrame("EA-ACTOR-1|WHAT|YQ==|YQ==|YQ==|YQ==|YQ==");
        assertEquals(3, b.router.malformedCount());
        assertEquals(0, b.router.receivedCount());
    }

    @Test
    void closingDetachesTheRouter() throws Exception {
        Node[] p = localPair();
        Node a = p[0];
        a.router.start();
        a.router.close();
        a.router.close(); // closing twice is fine
        ActorRef far = new ActorRef("x", p[1].name());
        a.system.send(far, new Message(null, far, "after close"));
        assertEquals(1, a.system.deadLetterCount());
        assertEquals(0, a.router.sentCount());
    }

    @Test
    void aNodeCannotListItselfAsAPeer() {
        String a = unique("rr-self");
        ActorSystem system = new ActorSystem(a);
        LocalTransport t = new LocalTransport(a);
        try {
            assertThrows(IllegalArgumentException.class,
                () -> new RemoteRouter(system, t, new LocationRegistry(), Map.of(a, a)));
        } finally {
            system.shutdown();
            t.close();
        }
    }
}
