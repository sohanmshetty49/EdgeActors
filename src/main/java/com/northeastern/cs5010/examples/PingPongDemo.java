package com.northeastern.cs5010.examples;

import com.northeastern.cs5010.actors.Actor;
import com.northeastern.cs5010.actors.ActorRef;
import com.northeastern.cs5010.actors.ActorSystem;
import com.northeastern.cs5010.actors.Message;
import com.northeastern.cs5010.transport.LocalTransport;
import com.northeastern.cs5010.transport.LocationRegistry;
import com.northeastern.cs5010.transport.RemoteRouter;
import com.northeastern.cs5010.transport.TCPTransport;
import com.northeastern.cs5010.transport.Transport;
import java.io.PrintStream;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Two ActorSystems, "edge" and "cloud", exchanging messages through the
 * {@link LocationRegistry} and a transport, wired together by
 * {@link RemoteRouter}.
 *
 * <p>The cloud node runs a "pong" actor. The edge node runs a "ping" actor and
 * finds "pong" through its own registry, which the routers fill in when the
 * actors start. The demo sends numbered pings from edge to cloud; pong replies
 * to each one, and the reply crosses back to ping on the edge node. Every hop
 * is printed, then a summary checks that every pong came back exactly once and
 * in order.
 *
 * <pre>
 * mvn -q compile
 * java -cp target/classes com.northeastern.cs5010.examples.PingPongDemo            # in-memory transport
 * java -cp target/classes com.northeastern.cs5010.examples.PingPongDemo --tcp      # real TCP sockets on this machine
 * java -cp target/classes com.northeastern.cs5010.examples.PingPongDemo --count 20
 * </pre>
 *
 * <p>Both nodes run in this one process. For two real machines, use
 * {@code migration.NodeMain} as described in the README.
 */
public final class PingPongDemo {

    /** The outcome of one run. */
    public record Result(int sent, List<String> pongs, long edgeSent, long cloudReceived,
                         long cloudSent, long edgeReceived, long deadLetters, long millis) {

        /** True if every ping got exactly one pong, in order, with nothing lost. */
        public boolean ok() {
            if (pongs.size() != sent || deadLetters != 0) {
                return false;
            }
            for (int i = 0; i < sent; i++) {
                if (!pongs.get(i).equals("pong-" + (i + 1))) {
                    return false;
                }
            }
            return true;
        }
    }

    /** Output and collected replies for one run, found by the actors through their node name. */
    private static final class Run {
        final PrintStream out;
        final List<String> pongs = new CopyOnWriteArrayList<>();

        Run(PrintStream out) {
            this.out = out;
        }
    }

    private static final Map<String, Run> RUNS = new ConcurrentHashMap<>();

    private PingPongDemo() {
    }

    /** Runs on the cloud node: replies "pong-N" to each "ping-N". */
    public static class PongActor extends Actor {
        @Override
        public void receive(Message message) {
            String ping = (String) message.getPayload();
            ActorRef from = message.getSender();
            Run run = RUNS.get(getSelf().getLocation());
            String pong = "pong-" + ping.substring("ping-".length());
            if (run != null) {
                run.out.printf("  %s/%s  received %s from %s/%s, replying %s%n",
                    getSelf().getLocation(), getSelf().getPath(), ping,
                    from.getLocation(), from.getPath(), pong);
            }
            try {
                system().send(from, new Message(getSelf(), from, pong));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Runs on the edge node: records each pong that comes back. */
    public static class PingActor extends Actor {
        @Override
        public void receive(Message message) {
            String pong = (String) message.getPayload();
            ActorRef from = message.getSender();
            Run run = RUNS.get(getSelf().getLocation());
            if (run != null) {
                run.out.printf("  %s/%s  received %s from %s/%s%n",
                    getSelf().getLocation(), getSelf().getPath(), pong,
                    from.getLocation(), from.getPath());
                run.pongs.add(pong);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        int code = run(args, System.out);
        if (code != 0) {
            System.exit(code);
        }
    }

    /**
     * Parses the arguments and runs the demo with nodes named "edge" and "cloud".
     *
     * @return 0 if every pong came back in order, 1 if not, 2 for bad arguments
     */
    static int run(String[] args, PrintStream out) throws Exception {
        boolean tcp = false;
        int count = 5;
        try {
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--tcp" -> tcp = true;
                    case "--count" -> {
                        if (i + 1 >= args.length) {
                            throw new IllegalArgumentException("--count needs a number");
                        }
                        count = Integer.parseInt(args[++i]);
                    }
                    default -> throw new IllegalArgumentException("unknown option: " + args[i]);
                }
            }
            if (count < 1) {
                throw new IllegalArgumentException("--count must be at least 1");
            }
        } catch (IllegalArgumentException e) {
            out.println(e.getMessage());
            out.println("usage: PingPongDemo [--tcp] [--count N]");
            return 2;
        }
        return run("edge", "cloud", tcp, count, out).ok() ? 0 : 1;
    }

    /**
     * Runs one ping-pong exchange between two nodes in this process.
     *
     * @param edgeName name of the node that sends pings
     * @param cloudName name of the node that answers them
     * @param tcp true for real TCP sockets on 127.0.0.1, false for the in-memory LocalTransport
     * @param count how many pings to send
     */
    public static Result run(String edgeName, String cloudName, boolean tcp, int count, PrintStream out)
            throws Exception {
        if (count < 1) {
            throw new IllegalArgumentException("count must be at least 1");
        }
        long start = System.nanoTime();
        Transport edgeTransport;
        Transport cloudTransport;
        String edgeAddress;
        String cloudAddress;
        if (tcp) {
            TCPTransport e = new TCPTransport(edgeName, 0);
            TCPTransport c = new TCPTransport(cloudName, 0);
            e.start();
            c.start();
            edgeTransport = e;
            cloudTransport = c;
            edgeAddress = "127.0.0.1:" + e.boundPort();
            cloudAddress = "127.0.0.1:" + c.boundPort();
        } else {
            edgeTransport = new LocalTransport(edgeName);
            cloudTransport = new LocalTransport(cloudName);
            edgeAddress = edgeName;
            cloudAddress = cloudName;
        }

        ActorSystem edge = new ActorSystem(edgeName);
        ActorSystem cloud = new ActorSystem(cloudName);
        LocationRegistry edgeRegistry = new LocationRegistry();
        LocationRegistry cloudRegistry = new LocationRegistry();
        RemoteRouter edgeRouter = new RemoteRouter(edge, edgeTransport, edgeRegistry, Map.of(cloudName, cloudAddress));
        RemoteRouter cloudRouter = new RemoteRouter(cloud, cloudTransport, cloudRegistry, Map.of(edgeName, edgeAddress));
        Run run = new Run(out);
        RUNS.put(edgeName, run);
        RUNS.put(cloudName, run);
        try {
            out.printf("Two nodes: %s and %s over %s%n", edgeName, cloudName,
                tcp ? "TCP (" + edgeAddress + " and " + cloudAddress + ")" : "LocalTransport (in memory)");
            edgeRouter.start();
            cloudRouter.start();

            cloud.actorOf(PongActor.class, "pong");
            ActorRef ping = edge.actorOf(PingActor.class, "ping");

            long deadline = System.currentTimeMillis() + 10_000;
            while (edge.actorFor("pong") == null) {
                if (System.currentTimeMillis() > deadline) {
                    throw new IllegalStateException(edgeName + " never learned where pong runs");
                }
                Thread.sleep(5);
            }
            ActorRef pong = edge.actorFor("pong");
            out.printf("Registry on %s: pong runs on %s%n", edgeName, edgeRegistry.getLocation("pong"));

            for (int i = 1; i <= count; i++) {
                out.printf("  %s/ping  sends ping-%d to %s/pong%n", edgeName, i, pong.getLocation());
                edge.send(pong, new Message(ping, pong, "ping-" + i));
            }

            deadline = System.currentTimeMillis() + 10_000;
            while (run.pongs.size() < count && System.currentTimeMillis() < deadline) {
                Thread.sleep(5);
            }
            Thread.sleep(50); // let any extra (duplicate) reply arrive so the check would see it

            Result result = new Result(count, List.copyOf(run.pongs),
                edgeRouter.sentCount(), cloudRouter.receivedCount(),
                cloudRouter.sentCount(), edgeRouter.receivedCount(),
                edge.deadLetterCount() + cloud.deadLetterCount(),
                (System.nanoTime() - start) / 1_000_000);
            out.printf("Summary: %d pings sent, %d pongs received, in order: %s%n",
                result.sent(), result.pongs().size(), result.ok() ? "yes" : "NO");
            out.printf("  %s router sent %d, %s router received %d; %s router sent %d, %s router received %d%n",
                edgeName, result.edgeSent(), cloudName, result.cloudReceived(),
                cloudName, result.cloudSent(), edgeName, result.edgeReceived());
            out.printf("  dead letters: %d, time: %d ms%n", result.deadLetters(), result.millis());
            return result;
        } finally {
            edgeRouter.close();
            cloudRouter.close();
            edge.shutdown();
            cloud.shutdown();
            edgeTransport.close();
            cloudTransport.close();
            RUNS.remove(edgeName, run);
            RUNS.remove(cloudName, run);
        }
    }
}
