package com.northeastern.cs5010.transport;

import com.northeastern.cs5010.actors.ActorRef;
import com.northeastern.cs5010.actors.ActorSystem;
import com.northeastern.cs5010.actors.Message;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Connects an {@link ActorSystem} to other nodes through the
 * {@link LocationRegistry} and a {@link Transport}.
 *
 * <ul>
 *   <li><b>Registry.</b> Every actor started on this node is registered under
 *       its name with this node as its location, and removed when it stops.
 *       The same change is announced to every peer, so each node's registry
 *       knows where the actors on the other nodes live, and
 *       {@code ActorSystem.actorFor(name)} can find them.</li>
 *   <li><b>Sending.</b> A message for an actor on another node is looked up
 *       in the registry (falling back to the node named in its ActorRef) and
 *       sent to that node over the transport.</li>
 *   <li><b>Receiving.</b> A message from another node is delivered to the
 *       local actor with that name; its sender is a reference to the remote
 *       actor, so replying with {@code system.send(message.getSender(), ...)}
 *       goes back across the network.</li>
 * </ul>
 *
 * <p>Nodes can start in any order: on start a router sends HELLO, and every
 * node that receives it replies with the actors it runs, so a node that
 * joins late still learns where everything is.
 *
 * <p>Works with both transports: {@link AsyncTransport} (TCP or TLS), which
 * calls back on arrival, and the plain {@link Transport}, such as
 * {@link LocalTransport}, which this router polls on its own thread.
 *
 * <p>Remote payloads must be text: the router sends them as strings and does
 * not use Java serialization or JSON. Every field of a frame is Base64
 * encoded, so any text payload is carried exactly. Messages from one sender to
 * one actor stay in order, because the transport keeps one ordered stream per
 * pair of nodes and the receiving mailbox is FIFO.
 */
public final class RemoteRouter implements ActorSystem.Remote, AutoCloseable {

    private static final System.Logger LOG = System.getLogger(RemoteRouter.class.getName());
    private static final String MAGIC = "EA-ACTOR-1";

    private final ActorSystem system;
    private final Transport transport;
    private final LocationRegistry registry;
    private final Map<String, String> peers;
    private final String self;
    /** Actors running on this node, so they can be announced to a node that joins later. */
    private final Set<String> localNames = ConcurrentHashMap.newKeySet();
    private volatile boolean running;
    private Thread poller;

    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong received = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong malformed = new AtomicLong();

    /**
     * @param system the local actor system
     * @param transport a started transport for this node
     * @param registry where actor locations are kept
     * @param peers every other node, by name, mapped to its transport address
     *              ({@code host:port} for TCP, the node name for LocalTransport)
     */
    public RemoteRouter(ActorSystem system, Transport transport, LocationRegistry registry,
                        Map<String, String> peers) {
        this.system = Objects.requireNonNull(system, "system");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.peers = Map.copyOf(peers);
        this.self = system.nodeName();
        if (this.peers.containsKey(self)) {
            throw new IllegalArgumentException("peers must not include this node: " + self);
        }
    }

    /** Starts receiving and attaches this router to the actor system. */
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        if (transport instanceof AsyncTransport async) {
            async.setListener((sender, frame) -> onFrame(frame));
        } else {
            poller = Thread.ofVirtual().name(self + "-router").start(this::poll);
        }
        system.attachRemote(this);
        broadcast(encode("HELLO", "", "", "", ""));
    }

    private void poll() {
        while (running) {
            try {
                String frame = transport.receive(self);
                if (frame != null) {
                    onFrame(frame);
                }
            } catch (InterruptedException e) {
                return; // closing
            } catch (Exception e) {
                LOG.log(System.Logger.Level.WARNING, "receive failed on " + self, e);
            }
        }
    }

    // --------------------------------------------------- ActorSystem.Remote

    @Override
    public boolean route(Message message) {
        ActorRef to = message.getRecipient();
        String node = registry.getLocation(to.getPath());
        if (node == null || node.equals(self)) {
            node = to.getLocation();
        }
        String address = peers.get(node);
        if (address == null) {
            LOG.log(System.Logger.Level.WARNING, "no route to node " + node + " for " + to.getPath());
            failed.incrementAndGet();
            return false;
        }
        if (!(message.getPayload() instanceof String text)) {
            throw new IllegalArgumentException("messages to other nodes must carry text, got "
                + (message.getPayload() == null ? "null" : message.getPayload().getClass().getName()));
        }
        ActorRef from = message.getSender();
        String frame = encode("MSG", to.getPath(),
            from == null ? "" : from.getPath(), from == null ? "" : from.getLocation(), text);
        if (sendFrame(address, frame)) {
            sent.incrementAndGet();
            return true;
        }
        failed.incrementAndGet();
        return false;
    }

    @Override
    public void actorStarted(ActorRef ref) {
        localNames.add(ref.getPath());
        registry.register(ref.getPath(), self);
        broadcast(encode("REG", ref.getPath(), "", "", ""));
    }

    @Override
    public void actorStopped(ActorRef ref) {
        localNames.remove(ref.getPath());
        if (self.equals(registry.getLocation(ref.getPath()))) {
            registry.remove(ref.getPath());
        }
        broadcast(encode("UNREG", ref.getPath(), "", "", ""));
    }

    @Override
    public String locate(String name) {
        return registry.getLocation(name);
    }

    // ----------------------------------------------------------- inbound

    /** Handles one frame from another node. Malformed frames are counted and ignored. */
    void onFrame(String frame) {
        String[] f = frame.split("\\|", -1);
        if (f.length != 7 || !MAGIC.equals(f[0])) {
            malformed.incrementAndGet();
            return;
        }
        String kind;
        String from;
        String name;
        String senderName;
        String senderNode;
        String payload;
        try {
            kind = f[1];
            from = decode(f[2]);
            name = decode(f[3]);
            senderName = decode(f[4]);
            senderNode = decode(f[5]);
            payload = decode(f[6]);
        } catch (IllegalArgumentException e) {
            malformed.incrementAndGet();
            return;
        }
        switch (kind) {
            case "MSG" -> {
                received.incrementAndGet();
                ActorRef sender = senderName.isEmpty() ? null : new ActorRef(senderName, senderNode);
                if (sender != null && registry.getLocation(senderName) == null) {
                    registry.register(senderName, senderNode); // so a reply finds its way back
                }
                try {
                    system.deliverLocal(name, new Message(sender, new ActorRef(name, self), payload));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            case "REG" -> registry.register(name, from);
            case "HELLO" -> {
                String address = peers.get(from);
                if (address != null) {
                    for (String local : localNames) {
                        sendFrame(address, encode("REG", local, "", "", ""));
                    }
                }
            }
            case "UNREG" -> {
                if (from.equals(registry.getLocation(name))) {
                    registry.remove(name);
                }
            }
            default -> malformed.incrementAndGet();
        }
    }

    // ---------------------------------------------------------- framing

    private String encode(String kind, String name, String senderName, String senderNode, String payload) {
        return MAGIC + "|" + kind + "|" + b64(self) + "|" + b64(name) + "|" + b64(senderName) + "|"
            + b64(senderNode) + "|" + b64(payload);
    }

    private static String b64(String s) {
        return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String s) {
        return new String(Base64.getDecoder().decode(s), StandardCharsets.UTF_8);
    }

    private void broadcast(String frame) {
        for (String address : peers.values()) {
            sendFrame(address, frame);
        }
    }

    private boolean sendFrame(String address, String frame) {
        if (transport instanceof LocalTransport && !LocalTransport.exists(address)) {
            // LocalTransport drops a send to a node that does not exist; report it instead.
            LOG.log(System.Logger.Level.WARNING, "no local node named " + address);
            return false;
        }
        try {
            transport.send(address, frame);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            LOG.log(System.Logger.Level.WARNING, "could not send to " + address + ": " + e.getMessage());
            return false;
        }
    }

    // ---------------------------------------------------------- monitoring

    /** Messages sent to other nodes. */
    public long sentCount() {
        return sent.get();
    }

    /** Messages received from other nodes. */
    public long receivedCount() {
        return received.get();
    }

    /** Messages that could not be sent: unknown node or a failed send. Each is also a dead letter. */
    public long failedCount() {
        return failed.get();
    }

    /** Frames that were not EdgeActors messages and were ignored. */
    public long malformedCount() {
        return malformed.get();
    }

    /** Detaches from the actor system and stops receiving. Does not close the transport. */
    @Override
    public synchronized void close() {
        if (!running) {
            return;
        }
        running = false;
        system.attachRemote(null);
        if (transport instanceof AsyncTransport async) {
            async.setListener(null);
        } else if (poller != null) {
            poller.interrupt();
        }
    }
}
