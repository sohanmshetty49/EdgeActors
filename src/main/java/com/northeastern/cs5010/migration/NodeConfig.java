package com.northeastern.cs5010.migration;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Command-line settings for one node.
 *
 * <pre>
 * --name pi                         this node's name (required)
 * --port 9100                       port to listen on (default 9100)
 * --peer mac=192.168.1.20:9100      another node, repeat for each peer
 * --tls certs/pi.p12                enable mutual TLS with this keystore
 * --password secret                 keystore password (or set EDGE_TLS_PASSWORD)
 * --auto-migrate cloud              migrate actors to this peer automatically when overloaded
 * --auto-depth 100                  mailbox depth that counts as overloaded (default 100)
 * --auto-cpu 0.8                    also migrate when CPU load reaches this fraction (default off)
 * --auto-adaptive                   learn this node's normal backlog instead of using a fixed depth
 * --ml-predictions 1234567          also migrate on the ML risk in this ThingSpeak channel (read key in
 *                                   THINGSPEAK_READ_KEY if the channel is private)
 * --ml-risk 70                      predicted risk, in percent, that triggers a migration (default 70)
 * --thingspeak                      send this node's readings to ThingSpeak (key in THINGSPEAK_WRITE_KEY)
 * --thingspeak-every 15             seconds between ThingSpeak uploads (default and minimum 15)
 * </pre>
 *
 * @param autoMigrate the automatic migration policy, or null when it is off
 * @param thingSpeakKey the ThingSpeak channel's write key, or null when uploads are off
 * @param thingSpeakInterval time between ThingSpeak uploads
 * @param autoAdaptive whether the adaptive overload rule is on
 * @param mlChannel ThingSpeak channel holding the ML predictions, or 0 when the ML trigger is off
 * @param mlReadKey read key for that channel, or null if it is public
 * @param mlRiskPercent predicted risk that triggers a migration
 */
public record NodeConfig(String name, int port, Map<String, String> peers, Path keystore, String keystorePassword,
                         AutoMigrator.Policy autoMigrate, String thingSpeakKey, Duration thingSpeakInterval,
                         boolean autoAdaptive, long mlChannel, String mlReadKey, double mlRiskPercent) {

    /** Environment variable that holds the predictions channel's read key, when it is private. */
    public static final String THINGSPEAK_READ_KEY_VARIABLE = "THINGSPEAK_READ_KEY";

    /** Default predicted risk, in percent, that triggers a migration. */
    public static final double DEFAULT_ML_RISK = 70;

    /** Environment variable that holds the ThingSpeak write key, so it never appears on the command line. */
    public static final String THINGSPEAK_KEY_VARIABLE = "THINGSPEAK_WRITE_KEY";

    /** The free ThingSpeak plan accepts one update every 15 seconds. */
    public static final int MIN_THINGSPEAK_SECONDS = 15;

    public static final int DEFAULT_AUTO_DEPTH = 100;

    public static final int DEFAULT_PORT = 9100;

    public boolean autoMigration() {
        return autoMigrate != null;
    }

    public boolean tls() {
        return keystore != null;
    }

    public boolean thingSpeak() {
        return thingSpeakKey != null;
    }

    public boolean mlTrigger() {
        return mlChannel > 0;
    }

    public static NodeConfig parse(String[] args, Map<String, String> env) {
        String name = null;
        int port = DEFAULT_PORT;
        Map<String, String> peers = new LinkedHashMap<>();
        Path keystore = null;
        String password = env.get("EDGE_TLS_PASSWORD");
        String autoTarget = null;
        Integer autoDepth = null;
        Double autoCpu = null;
        boolean thingSpeak = false;
        Integer thingSpeakSeconds = null;
        boolean adaptive = false;
        Long mlChannel = null;
        Double mlRisk = null;
        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            switch (flag) {
                case "--name" -> name = value(args, ++i, flag);
                case "--port" -> port = parsePort(value(args, ++i, flag));
                case "--peer" -> addPeer(peers, value(args, ++i, flag));
                case "--tls" -> keystore = Path.of(value(args, ++i, flag));
                case "--password" -> password = value(args, ++i, flag);
                case "--auto-migrate" -> autoTarget = value(args, ++i, flag);
                case "--auto-depth" -> autoDepth = parseInt(value(args, ++i, flag), flag);
                case "--auto-cpu" -> autoCpu = parseFraction(value(args, ++i, flag), flag);
                case "--thingspeak" -> thingSpeak = true;
                case "--thingspeak-every" -> thingSpeakSeconds = parseInt(value(args, ++i, flag), flag);
                case "--auto-adaptive" -> adaptive = true;
                case "--ml-predictions" -> mlChannel = parseChannel(value(args, ++i, flag), flag);
                case "--ml-risk" -> mlRisk = parsePercent(value(args, ++i, flag), flag);
                default -> throw new IllegalArgumentException("unknown option " + flag);
            }
        }
        if (name == null) {
            throw new IllegalArgumentException("--name is required");
        }
        if (keystore != null && password == null) {
            throw new IllegalArgumentException("--tls needs --password or the EDGE_TLS_PASSWORD variable");
        }
        AutoMigrator.Policy auto = null;
        if (autoTarget == null) {
            if (autoDepth != null || autoCpu != null || adaptive || mlChannel != null || mlRisk != null) {
                throw new IllegalArgumentException("--auto-depth, --auto-cpu, --auto-adaptive, --ml-predictions"
                    + " and --ml-risk need --auto-migrate <node>");
            }
        } else {
            if (!peers.containsKey(autoTarget)) {
                throw new IllegalArgumentException("--auto-migrate must name a --peer, got " + autoTarget);
            }
            if (mlRisk != null && mlChannel == null) {
                throw new IllegalArgumentException("--ml-risk needs --ml-predictions <channel>");
            }
            // With the adaptive rule on and no --auto-depth, the fixed depth is switched off.
            int depth = autoDepth != null ? autoDepth : adaptive ? Integer.MAX_VALUE : DEFAULT_AUTO_DEPTH;
            auto = AutoMigrator.Policy.of(autoTarget, depth, autoCpu == null ? 0 : autoCpu);
        }
        String mlReadKey = mlChannel == null ? null : env.get(THINGSPEAK_READ_KEY_VARIABLE);
        if (mlReadKey != null && mlReadKey.isBlank()) {
            mlReadKey = null;
        }
        String thingSpeakKey = null;
        if (!thingSpeak) {
            if (thingSpeakSeconds != null) {
                throw new IllegalArgumentException("--thingspeak-every needs --thingspeak");
            }
        } else {
            thingSpeakKey = env.get(THINGSPEAK_KEY_VARIABLE);
            if (thingSpeakKey == null || thingSpeakKey.isBlank()) {
                throw new IllegalArgumentException("--thingspeak needs the " + THINGSPEAK_KEY_VARIABLE + " variable");
            }
            if (thingSpeakSeconds != null && thingSpeakSeconds < MIN_THINGSPEAK_SECONDS) {
                throw new IllegalArgumentException("--thingspeak-every must be at least " + MIN_THINGSPEAK_SECONDS
                    + " seconds, got " + thingSpeakSeconds);
            }
        }
        Duration every = Duration.ofSeconds(thingSpeakSeconds == null ? MIN_THINGSPEAK_SECONDS : thingSpeakSeconds);
        return new NodeConfig(name, port, Collections.unmodifiableMap(peers), keystore, password, auto,
            thingSpeakKey, every, adaptive, mlChannel == null ? 0 : mlChannel, mlReadKey,
            mlRisk == null ? DEFAULT_ML_RISK : mlRisk);
    }

    public static String usage() {
        return "usage: NodeMain --name <node> [--port <port>] [--peer <node>=<host>:<port> ...]"
            + " [--tls <keystore.p12> --password <password>]"
            + " [--auto-migrate <node> [--auto-depth <n>] [--auto-cpu <0..1>] [--auto-adaptive]"
            + " [--ml-predictions <channel> [--ml-risk <percent>]]]"
            + " [--thingspeak [--thingspeak-every <seconds>]]";
    }

    private static String value(String[] args, int index, String flag) {
        if (index >= args.length) {
            throw new IllegalArgumentException(flag + " needs a value");
        }
        return args[index];
    }

    private static int parseInt(String raw, String flag) {
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(flag + " needs a whole number, got " + raw);
        }
    }

    private static long parseChannel(String raw, String flag) {
        long value;
        try {
            value = Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(flag + " needs a ThingSpeak channel id, got " + raw);
        }
        if (value <= 0) {
            throw new IllegalArgumentException(flag + " needs a ThingSpeak channel id, got " + raw);
        }
        return value;
    }

    private static double parsePercent(String raw, String flag) {
        double value;
        try {
            value = Double.parseDouble(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(flag + " needs a percentage above 0 and at most 100, got " + raw);
        }
        if (!(value > 0 && value <= 100)) {
            throw new IllegalArgumentException(flag + " needs a percentage above 0 and at most 100, got " + raw);
        }
        return value;
    }

    private static double parseFraction(String raw, String flag) {
        double value;
        try {
            value = Double.parseDouble(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(flag + " needs a number between 0 and 1, got " + raw);
        }
        if (!(value > 0 && value <= 1)) {
            throw new IllegalArgumentException(flag + " needs a number between 0 and 1, got " + raw);
        }
        return value;
    }

    private static int parsePort(String raw) {
        int port = Integer.parseInt(raw);
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException("port out of range: " + raw);
        }
        return port;
    }

    private static void addPeer(Map<String, String> peers, String spec) {
        int eq = spec.indexOf('=');
        int colon = spec.lastIndexOf(':');
        if (eq <= 0 || colon <= eq + 1 || colon == spec.length() - 1) {
            throw new IllegalArgumentException("--peer must look like name=host:port, got " + spec);
        }
        peers.put(spec.substring(0, eq), spec.substring(eq + 1));
    }
}
