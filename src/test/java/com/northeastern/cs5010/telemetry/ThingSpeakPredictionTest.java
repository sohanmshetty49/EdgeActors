package com.northeastern.cs5010.telemetry;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.OptionalDouble;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Reading the ML model's overload risk from the ThingSpeak predictions channel. */
class ThingSpeakPredictionTest {

    private static String entry(long id, String risk) {
        return "{\"created_at\":\"2026-12-28T07:00:00Z\",\"entry_id\":" + id + ",\"field1\":" + risk + "}";
    }

    /** Hands out the given bodies one per fetch, repeating the last one. */
    private static ThingSpeakPrediction.Fetcher replies(String... bodies) {
        Deque<String> queue = new ArrayDeque<>(List.of(bodies));
        return uri -> queue.size() > 1 ? queue.poll() : queue.peek();
    }

    @Test
    void parsesTheLatestEntry() {
        assertEquals(new ThingSpeakPrediction.Entry(12, 82.5),
            ThingSpeakPrediction.parse(entry(12, "\"82.5\"")).orElseThrow());
        assertTrue(ThingSpeakPrediction.parse(entry(12, "null")).isEmpty(), "no value yet");
        assertTrue(ThingSpeakPrediction.parse(entry(12, "\"high\"")).isEmpty());
        assertTrue(ThingSpeakPrediction.parse(entry(12, "\"NaN\"")).isEmpty());
        assertTrue(ThingSpeakPrediction.parse("-1").isEmpty(), "ThingSpeak's answer for a private or missing channel");
        assertTrue(ThingSpeakPrediction.parse(null).isEmpty());
    }

    @Test
    void ignoresTheEntryAlreadyThereAndHandsOutEachNewOneOnce() {
        ThingSpeakPrediction p = new ThingSpeakPrediction(42, null, Duration.ofSeconds(15),
            replies(entry(5, "\"90\""), entry(5, "\"90\""), entry(6, "\"82\""), entry(6, "\"82\"")));
        assertFalse(p.poll(), "the entry from before this node started may be stale");
        assertEquals(OptionalDouble.empty(), p.takeNewRisk());
        assertEquals(90, p.latestRisk(), 1e-9);
        assertFalse(p.poll(), "same entry again");
        assertTrue(p.poll(), "a new prediction");
        assertEquals(OptionalDouble.of(82), p.takeNewRisk());
        assertEquals(OptionalDouble.empty(), p.takeNewRisk(), "used once");
        assertFalse(p.poll());
        assertEquals(OptionalDouble.empty(), p.takeNewRisk());
        p.close();
    }

    @Test
    void failedReadsAreSkipped() {
        ThingSpeakPrediction p = new ThingSpeakPrediction(42, null, Duration.ofSeconds(15), uri -> {
            throw new IOException("offline");
        });
        assertFalse(p.poll());
        assertTrue(Double.isNaN(p.latestRisk()));
        ThingSpeakPrediction bad = new ThingSpeakPrediction(42, null, Duration.ofSeconds(15), replies("garbage"));
        assertFalse(bad.poll());
        ThingSpeakPrediction interrupted = new ThingSpeakPrediction(42, null, Duration.ofSeconds(15), uri -> {
            throw new InterruptedException();
        });
        assertFalse(interrupted.poll());
        assertTrue(Thread.interrupted(), "the interrupt flag is kept");
        p.close();
        bad.close();
        interrupted.close();
    }

    @Test
    void readKeyIsAddedOnlyWhenGiven() {
        assertEquals(URI.create("https://api.thingspeak.com/channels/42/fields/1/last.json"),
            ThingSpeakPrediction.uri(42, null));
        assertEquals(URI.create("https://api.thingspeak.com/channels/42/fields/1/last.json"),
            ThingSpeakPrediction.uri(42, " "));
        assertEquals(URI.create("https://api.thingspeak.com/channels/42/fields/1/last.json?api_key=AB%26C"),
            ThingSpeakPrediction.uri(42, "AB&C"));
    }

    @Test
    void startPollsOnScheduleAndSurvivesErrors() throws Exception {
        List<URI> asked = new CopyOnWriteArrayList<>();
        CountDownLatch polls = new CountDownLatch(3);
        ThingSpeakPrediction p = new ThingSpeakPrediction(42, "KEY", Duration.ofMillis(10), uri -> {
            asked.add(uri);
            polls.countDown();
            if (asked.size() == 1) {
                throw new IllegalStateException("bad reply");
            }
            return entry(asked.size(), "\"75\"");
        });
        p.start();
        p.start();
        assertTrue(polls.await(5, TimeUnit.SECONDS));
        p.close();
        assertTrue(asked.get(0).toString().endsWith("api_key=KEY"));
        assertEquals(75, p.latestRisk(), 1e-9);
    }

    @Test
    void rejectsBadSettings() {
        ThingSpeakPrediction.Fetcher f = uri -> "";
        assertThrows(IllegalArgumentException.class, () -> new ThingSpeakPrediction(0, null, Duration.ofSeconds(1), f));
        assertThrows(IllegalArgumentException.class, () -> new ThingSpeakPrediction(1, null, Duration.ZERO, f));
        assertThrows(NullPointerException.class, () -> new ThingSpeakPrediction(1, null, Duration.ofSeconds(1), null));
        assertNotNull(ThingSpeakPrediction.httpFetcher());
    }
}
