package com.northeastern.cs5010.telemetry;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Uploading readings to ThingSpeak, with a fake sender so the tests stay offline. */
class ThingSpeakPublisherTest {

    private static final NodeTelemetry.Sample SAMPLE =
        new NodeTelemetry.Sample(48.312, 37.5, 61.25, 0, 512, 2, 3, 1234.567);

    @Test
    void formBodyHasTheKeyAndTheEightFieldsInOrder() {
        assertEquals("api_key=KEY&field1=48.31&field2=37.50&field3=61.25&field4=0&field5=512&field6=2"
            + "&field7=3&field8=1234.57", ThingSpeakPublisher.formBody("KEY", SAMPLE));
    }

    @Test
    void unknownValuesAreLeftOutAndTheKeyIsEncoded() {
        NodeTelemetry.Sample mac = new NodeTelemetry.Sample(Double.NaN, 10, 20, Double.NaN, 0, 1, 0,
            Double.POSITIVE_INFINITY);
        assertEquals("api_key=a+b%26c&field2=10&field3=20&field5=0&field6=1&field7=0",
            ThingSpeakPublisher.formBody("a b&c", mac));
    }

    @Test
    void numbersAlwaysUseADot() {
        assertEquals("3", ThingSpeakPublisher.format(3.0));
        assertEquals("-2", ThingSpeakPublisher.format(-2.0));
        assertEquals("0.50", ThingSpeakPublisher.format(0.5));
        assertEquals("48.31", ThingSpeakPublisher.format(48.312));
    }

    @Test
    void acceptedUploadIsCounted() {
        List<String> bodies = new CopyOnWriteArrayList<>();
        ThingSpeakPublisher p = new ThingSpeakPublisher(() -> SAMPLE, "KEY", Duration.ofSeconds(15),
            (endpoint, body) -> {
                assertEquals(ThingSpeakPublisher.ENDPOINT, endpoint);
                bodies.add(body);
                return "42\n";
            });
        assertTrue(p.publishOnce());
        assertEquals(1, p.publishedCount());
        assertEquals(0, p.failedCount());
        assertEquals(1, bodies.size());
        assertTrue(bodies.get(0).startsWith("api_key=KEY&field1="));
        p.close();
    }

    @Test
    void rejectedOrFailedUploadsAreCountedNotThrown() {
        for (ThingSpeakPublisher.Sender sender : List.<ThingSpeakPublisher.Sender>of(
                (e, b) -> "0",
                (e, b) -> "",
                (e, b) -> null,
                (e, b) -> {
                    throw new IOException("network down");
                })) {
            ThingSpeakPublisher p = new ThingSpeakPublisher(() -> SAMPLE, "KEY", Duration.ofSeconds(15), sender);
            assertFalse(p.publishOnce());
            assertEquals(0, p.publishedCount());
            assertEquals(1, p.failedCount());
            p.close();
        }
    }

    @Test
    void interruptedUploadKeepsTheInterruptFlag() {
        ThingSpeakPublisher p = new ThingSpeakPublisher(() -> SAMPLE, "KEY", Duration.ofSeconds(15),
            (e, b) -> {
                throw new InterruptedException();
            });
        assertFalse(p.publishOnce());
        assertTrue(Thread.interrupted(), "the flag is restored, and this call clears it again");
        assertEquals(1, p.failedCount());
        p.close();
    }

    @Test
    void startUploadsRightAwayAndThenOnSchedule() throws Exception {
        CountDownLatch uploads = new CountDownLatch(3);
        ThingSpeakPublisher p = new ThingSpeakPublisher(() -> SAMPLE, "KEY", Duration.ofMillis(20),
            (e, b) -> {
                uploads.countDown();
                return "1";
            });
        p.start();
        p.start();
        assertTrue(uploads.await(5, TimeUnit.SECONDS));
        p.close();
        assertTrue(p.publishedCount() >= 3);
        assertEquals(Duration.ofMillis(20), p.interval());
    }

    @Test
    void aFailingReadingDoesNotStopTheSchedule() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch recovered = new CountDownLatch(1);
        ThingSpeakPublisher p = new ThingSpeakPublisher(() -> {
            if (calls.incrementAndGet() == 1) {
                throw new IllegalStateException("sensor glitch");
            }
            return SAMPLE;
        }, "KEY", Duration.ofMillis(20), (e, b) -> {
            recovered.countDown();
            return "1";
        });
        p.start();
        assertTrue(recovered.await(5, TimeUnit.SECONDS));
        p.close();
        assertTrue(p.failedCount() >= 1);
        assertTrue(p.publishedCount() >= 1);
    }

    @Test
    void rejectsBadSettings() {
        ThingSpeakPublisher.Sender ok = (e, b) -> "1";
        assertThrows(IllegalArgumentException.class,
            () -> new ThingSpeakPublisher(() -> SAMPLE, " ", Duration.ofSeconds(15), ok));
        assertThrows(IllegalArgumentException.class,
            () -> new ThingSpeakPublisher(() -> SAMPLE, "KEY", Duration.ZERO, ok));
        assertThrows(IllegalArgumentException.class,
            () -> new ThingSpeakPublisher(() -> SAMPLE, "KEY", Duration.ofSeconds(-1), ok));
        assertThrows(NullPointerException.class,
            () -> new ThingSpeakPublisher(null, "KEY", Duration.ofSeconds(15), ok));
    }

    @Test
    void realSenderCanBeCreatedWithoutNetwork() {
        assertNotNull(ThingSpeakPublisher.httpSender());
        assertEquals(URI.create("https://api.thingspeak.com/update"), ThingSpeakPublisher.ENDPOINT);
        assertEquals(Duration.ofSeconds(15), ThingSpeakPublisher.FREE_PLAN_INTERVAL);
    }

    @Test
    void tickRunsBetweenUploadsAndSurvivesFailures() throws Exception {
        AtomicInteger ticks = new AtomicInteger();
        CountDownLatch many = new CountDownLatch(5);
        ThingSpeakPublisher p = new ThingSpeakPublisher(() -> SAMPLE, "KEY", Duration.ofHours(1),
            (e, b) -> "1", () -> {
                many.countDown();
                if (ticks.incrementAndGet() == 1) {
                    throw new IllegalStateException("first tick fails");
                }
            }, Duration.ofMillis(10));
        p.start();
        assertTrue(many.await(5, TimeUnit.SECONDS), "ticks keep running after one fails");
        p.close();
        assertEquals(1, p.publishedCount(), "only the first upload in an hour-long interval");
        assertThrows(IllegalArgumentException.class, () -> new ThingSpeakPublisher(() -> SAMPLE, "KEY",
            Duration.ofSeconds(15), (e, b) -> "1", () -> { }, Duration.ZERO));
    }
}
