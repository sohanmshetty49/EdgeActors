package com.northeastern.cs5010.migration;

import static org.junit.jupiter.api.Assertions.*;

import com.northeastern.cs5010.telemetry.ThingSpeakPrediction;
import com.northeastern.cs5010.telemetry.ThingSpeakPublisher;
import com.northeastern.cs5010.transport.TlsFixtures;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Runs whole nodes the way the Pi does, with scripted input. */
class NodeMainTest {

    @Test
    void runsCommandsUntilQuit() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int code = run(new String[] {"--name", "solo", "--port", "0"},
            "help\nspawn c\nsend c 3\nstatus c\n\nquit\nsend c 3\n", out, Map.of());
        String text = out.toString(StandardCharsets.UTF_8);
        assertEquals(0, code);
        assertTrue(text.contains("node solo listening on port 0 over plain TCP"), text);
        assertTrue(text.contains("count=3 sum=6 outOfOrder=0"), text);
        assertFalse(text.contains("(4..6)"), "commands after quit are not run");
    }

    @Test
    void runsOverTlsUntilEndOfInput() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        String keystore = TlsFixtures.dir().resolve("cluster.p12").toString();
        int code = run(new String[] {"--name", "secure", "--port", "0", "--tls", keystore},
            "stats\n", out, Map.of("EDGE_TLS_PASSWORD", TlsFixtures.PASSWORD));
        String text = out.toString(StandardCharsets.UTF_8);
        assertEquals(0, code);
        assertTrue(text.contains("with mutual TLS"), text);
        assertTrue(text.contains("node=secure framesSent=0"), text);
    }

    @Test
    void exitAlsoStopsTheNode() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertEquals(0, run(new String[] {"--name", "solo", "--port", "0"}, "exit\nhelp\n", out, Map.of()));
        assertFalse(out.toString(StandardCharsets.UTF_8).contains("spawn <actor>"));
    }

    @Test
    void badArgumentsPrintUsage() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertEquals(2, run(new String[] {"--port", "1"}, "", out, Map.of()));
        assertTrue(out.toString(StandardCharsets.UTF_8).contains("usage:"));
    }

    @Test
    void unreadableKeystoreFails() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertEquals(1, run(new String[] {"--name", "x", "--tls", "/no/such/file.p12", "--password", "p"},
            "", out, Map.of()));
        assertTrue(out.toString(StandardCharsets.UTF_8).contains("could not load TLS keystore"));
    }

    @Test
    void defaultHostKnowsTheCounter() {
        assertTrue(NodeMain.defaultHost().canInstall(CounterActor.TYPE));
        assertTrue(NodeMain.defaultHost().canInstall(WorkerActor.TYPE));
    }

    private static int run(String[] args, String input, ByteArrayOutputStream out, Map<String, String> env)
            throws Exception {
        try (PrintStream ps = new PrintStream(out, true, StandardCharsets.UTF_8)) {
            return NodeMain.run(args, env, new BufferedReader(new StringReader(input)), ps);
        }
    }

    @Test
    void uploadsReadingsToThingSpeakWhenAsked() throws Exception {
        List<String> bodies = new CopyOnWriteArrayList<>();
        CountDownLatch uploaded = new CountDownLatch(1);
        ThingSpeakPublisher.Sender fake = (endpoint, body) -> {
            bodies.add(body);
            uploaded.countDown();
            return "1";
        };
        // Hold the shell until the first upload has gone out, so the test does not race the timer.
        BufferedReader in = new BufferedReader(new StringReader("spawn c\nsend c 3\n")) {
            private boolean waited;

            @Override
            public String readLine() throws java.io.IOException {
                if (!waited) {
                    waited = true;
                    try {
                        assertTrue(uploaded.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.readLine();
            }
        };
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int code = NodeMain.run(new String[] {"--name", "pi", "--port", "0", "--thingspeak"},
            Map.of(NodeConfig.THINGSPEAK_KEY_VARIABLE, "WRITEKEY"), in,
            new PrintStream(out, true, StandardCharsets.UTF_8), fake);
        String text = out.toString(StandardCharsets.UTF_8);
        assertEquals(0, code);
        assertTrue(text.contains("ThingSpeak uploads on: every 15 s"), text);
        assertFalse(text.contains("WRITEKEY"), "the key is never printed");
        assertTrue(bodies.get(0).startsWith("api_key=WRITEKEY&"), bodies.get(0));
        assertTrue(bodies.get(0).contains("&field6=0"), "no actors yet at the first upload: " + bodies.get(0));
    }

    @Test
    void startsTheAdaptiveRuleAndTheMlTriggerWhenAsked() throws Exception {
        List<java.net.URI> asked = new CopyOnWriteArrayList<>();
        CountDownLatch polled = new CountDownLatch(1);
        ThingSpeakPrediction.Fetcher fake = uri -> {
            asked.add(uri);
            polled.countDown();
            return "{\"entry_id\":3,\"field1\":\"20\"}";
        };
        BufferedReader in = new BufferedReader(new StringReader("")) {
            @Override
            public String readLine() throws java.io.IOException {
                try {
                    assertTrue(polled.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return super.readLine();
            }
        };
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int code = NodeMain.run(new String[] {"--name", "pi", "--port", "0", "--peer", "mac=127.0.0.1:1",
                "--auto-migrate", "mac", "--auto-adaptive", "--ml-predictions", "3629875", "--ml-risk", "75"},
            Map.of(NodeConfig.THINGSPEAK_READ_KEY_VARIABLE, "READKEY"), in,
            new PrintStream(out, true, StandardCharsets.UTF_8), (e, b) -> "1", fake);
        String text = out.toString(StandardCharsets.UTF_8);
        assertEquals(0, code);
        assertTrue(text.contains("auto-migration on: to mac when a queue keeps growing"), text);
        assertTrue(text.contains("predicted risk reaches 75%"), text);
        assertTrue(text.contains("reading ML predictions from ThingSpeak channel 3629875 every 15 s"), text);
        assertFalse(text.contains("READKEY"), "the key is never printed");
        assertTrue(asked.get(0).toString().contains("/channels/3629875/fields/1/last.json"), asked.get(0).toString());
    }
}
