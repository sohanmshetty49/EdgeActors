package com.northeastern.cs5010.migration;

import com.northeastern.cs5010.telemetry.NodeTelemetry;
import com.northeastern.cs5010.telemetry.SystemStats;
import com.northeastern.cs5010.telemetry.ThingSpeakPrediction;
import com.northeastern.cs5010.telemetry.ThingSpeakPublisher;
import com.northeastern.cs5010.transport.FramedTransport;
import com.northeastern.cs5010.transport.LocationRegistry;
import com.northeastern.cs5010.transport.TCPTransport;
import com.northeastern.cs5010.transport.TlsContexts;
import com.northeastern.cs5010.transport.TlsTransport;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Runs one EdgeActors node from the command line, on the Pi or on a laptop.
 *
 * <pre>
 * java -cp target/edge-actors-0.1.0.jar com.northeastern.cs5010.migration.NodeMain \
 *      --name pi --port 9100 --peer mac=192.168.1.20:9100
 * </pre>
 */
public final class NodeMain {

    private NodeMain() {
    }

    public static void main(String[] args) throws IOException {
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        System.exit(run(args, System.getenv(), in, System.out));
    }

    /** Runs the node until "quit" or end of input. Returns the process exit code. */
    static int run(String[] args, Map<String, String> env, BufferedReader in, PrintStream out) throws IOException {
        return run(args, env, in, out, ThingSpeakPublisher.httpSender(), ThingSpeakPrediction.httpFetcher());
    }

    /** Same, with the sender ThingSpeak uploads go through; tests pass a fake so they stay offline. */
    static int run(String[] args, Map<String, String> env, BufferedReader in, PrintStream out,
                   ThingSpeakPublisher.Sender thingSpeakSender) throws IOException {
        return run(args, env, in, out, thingSpeakSender, ThingSpeakPrediction.httpFetcher());
    }

    /** Same, with the fetcher ML predictions are read through; tests pass a fake. */
    static int run(String[] args, Map<String, String> env, BufferedReader in, PrintStream out,
                   ThingSpeakPublisher.Sender thingSpeakSender, ThingSpeakPrediction.Fetcher predictionFetcher)
            throws IOException {
        NodeConfig config;
        try {
            config = NodeConfig.parse(args, env);
        } catch (IllegalArgumentException e) {
            out.println(e.getMessage());
            out.println(NodeConfig.usage());
            return 2;
        }
        FramedTransport transport;
        try {
            transport = createTransport(config);
        } catch (GeneralSecurityException | IOException e) {
            out.println("could not load TLS keystore: " + e.getMessage());
            return 1;
        }
        transport.start();
        LocalActorHost host = defaultHost();
        LocationRegistry registry = new LocationRegistry();
        try (MigrationManager manager = new MigrationManager(host, registry, transport, config.peers(),
                 MigrationManager.Config.defaults());
             ThingSpeakPrediction predictions = config.mlTrigger()
                 ? new ThingSpeakPrediction(config.mlChannel(), config.mlReadKey(), PREDICTION_POLL, predictionFetcher)
                 : null;
             AutoMigrator auto = config.autoMigration() ? autoMigrator(config, manager, host, predictions) : null;
             ThingSpeakPublisher telemetry = config.thingSpeak()
                 ? thingSpeakPublisher(config, host, manager, thingSpeakSender) : null) {
            NodeShell shell = new NodeShell(manager, host, registry, transport);
            out.println("node " + config.name() + " listening on port " + config.port()
                + (config.tls() ? " with mutual TLS" : " over plain TCP") + ", peers " + config.peers());
            if (auto != null) {
                auto.start();
                out.println("auto-migration on: " + auto.describe());
            }
            if (predictions != null) {
                predictions.start();
                out.println("reading ML predictions from ThingSpeak channel " + config.mlChannel()
                    + " every " + PREDICTION_POLL.toSeconds() + " s");
            }
            if (telemetry != null) {
                telemetry.start();
                out.println("ThingSpeak uploads on: every " + telemetry.interval().toSeconds() + " s");
            }
            out.println("type help for commands");
            String line;
            while ((line = in.readLine()) != null) {
                String command = line.trim();
                if (command.equals("quit") || command.equals("exit")) {
                    break;
                }
                String result = shell.execute(line);
                if (!result.isEmpty()) {
                    out.println(result);
                }
            }
        } finally {
            transport.close();
        }
        return 0;
    }

    /** How often the node checks ThingSpeak for a new ML prediction. */
    static final Duration PREDICTION_POLL = Duration.ofSeconds(15);

    /** Builds the auto-migrator with whichever of the adaptive rule and the ML trigger are on. */
    static AutoMigrator autoMigrator(NodeConfig config, MigrationManager manager, LocalActorHost host,
                                     ThingSpeakPrediction predictions) {
        AdaptiveOverload adaptive = config.autoAdaptive() ? new AdaptiveOverload(AdaptiveOverload.Settings.defaults())
            : null;
        AutoMigrator.MlTrigger ml = predictions == null ? null
            : new AutoMigrator.MlTrigger(predictions::takeNewRisk, config.mlRiskPercent());
        return new AutoMigrator(manager, host, config.autoMigrate(), adaptive, ml);
    }

    /** Builds the uploader that sends this node's readings to ThingSpeak; tests pass a fake sender. */
    static ThingSpeakPublisher thingSpeakPublisher(NodeConfig config, LocalActorHost host, MigrationManager manager,
                                                   ThingSpeakPublisher.Sender sender) {
        NodeTelemetry readings = new NodeTelemetry(host, manager::commitCount, new SystemStats());
        // Checking the queue every quarter second catches spikes the 15 second uploads would miss.
        return new ThingSpeakPublisher(readings::sample, config.thingSpeakKey(), config.thingSpeakInterval(), sender,
            readings::observe, Duration.ofMillis(250));
    }

    static FramedTransport createTransport(NodeConfig config) throws IOException, GeneralSecurityException {
        if (!config.tls()) {
            return new TCPTransport(config.name(), config.port());
        }
        return new TlsTransport(config.name(), config.port(),
            TlsContexts.fromKeystore(config.keystore(), config.keystorePassword().toCharArray()));
    }

    /** The actor types every node can create or receive. */
    static LocalActorHost defaultHost() {
        Map<String, Supplier<? extends MigratableActor>> factories = Map.of(
            CounterActor.TYPE, CounterActor::new,
            WorkerActor.TYPE, WorkerActor::new,
            BlobActor.TYPE, BlobActor::new);
        return new LocalActorHost(factories);
    }
}
