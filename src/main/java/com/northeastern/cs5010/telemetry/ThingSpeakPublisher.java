package com.northeastern.cs5010.telemetry;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Sends a node's readings to a ThingSpeak channel at a fixed interval, so the
 * Pi's health and its actors' activity can be watched live and analysed in
 * MATLAB.
 *
 * <p>Each upload is one HTTP POST to ThingSpeak's update endpoint with the
 * channel's write key and up to eight fields. ThingSpeak answers with the new
 * entry number, or {@code 0} when it rejects the update (a wrong key, or
 * updates sent faster than the plan allows: every 15 seconds on the free
 * plan). A failed upload is logged and counted; it never stops the node or
 * the schedule.
 *
 * <p>The write key is never logged.
 */
public final class ThingSpeakPublisher implements AutoCloseable {

    /** ThingSpeak's endpoint for writing one entry to a channel. */
    public static final URI ENDPOINT = URI.create("https://api.thingspeak.com/update");

    /** The free plan accepts one update every 15 seconds per channel. */
    public static final Duration FREE_PLAN_INTERVAL = Duration.ofSeconds(15);

    private static final System.Logger LOG = System.getLogger(ThingSpeakPublisher.class.getName());

    /** Sends a form-encoded body and returns ThingSpeak's reply. Tests pass a fake. */
    @FunctionalInterface
    public interface Sender {
        String post(URI endpoint, String formBody) throws IOException, InterruptedException;
    }

    private final Supplier<NodeTelemetry.Sample> readings;
    private final String writeKey;
    private final Duration interval;
    private final Sender sender;
    private final Runnable tick;
    private final Duration tickInterval;
    private final ScheduledExecutorService timer;
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private boolean started;

    public ThingSpeakPublisher(Supplier<NodeTelemetry.Sample> readings, String writeKey, Duration interval,
                               Sender sender) {
        this(readings, writeKey, interval, sender, () -> { }, interval);
    }

    /**
     * Same, plus a tick that runs more often than the uploads, such as
     * {@code telemetry::observe} every 250 ms so short spikes are not missed.
     */
    public ThingSpeakPublisher(Supplier<NodeTelemetry.Sample> readings, String writeKey, Duration interval,
                               Sender sender, Runnable tick, Duration tickInterval) {
        this.tick = Objects.requireNonNull(tick, "tick");
        this.tickInterval = Objects.requireNonNull(tickInterval, "tickInterval");
        if (tickInterval.isZero() || tickInterval.isNegative()) {
            throw new IllegalArgumentException("tickInterval must be positive");
        }
        this.readings = Objects.requireNonNull(readings, "readings");
        this.writeKey = Objects.requireNonNull(writeKey, "writeKey");
        this.interval = Objects.requireNonNull(interval, "interval");
        this.sender = Objects.requireNonNull(sender, "sender");
        if (writeKey.isBlank()) {
            throw new IllegalArgumentException("ThingSpeak needs a write key");
        }
        if (interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("interval must be positive");
        }
        this.timer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "thingspeak-publisher");
            t.setDaemon(true);
            return t;
        });
    }

    /** Starts uploading: the first reading goes out right away, then one per interval. */
    public synchronized void start() {
        if (started) {
            return;
        }
        started = true;
        timer.scheduleWithFixedDelay(this::tickQuietly, 0, tickInterval.toMillis(), TimeUnit.MILLISECONDS);
        timer.scheduleWithFixedDelay(this::publishQuietly, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void tickQuietly() {
        try {
            tick.run();
        } catch (RuntimeException e) {
            // A failed tick must not cancel the schedule.
            LOG.log(System.Logger.Level.DEBUG, "ThingSpeak tick failed", e);
        }
    }

    private void publishQuietly() {
        try {
            publishOnce();
        } catch (RuntimeException e) {
            // A failed reading must not cancel the schedule.
            failed.incrementAndGet();
            LOG.log(System.Logger.Level.WARNING, "ThingSpeak reading failed", e);
        }
    }

    /** Takes one reading and uploads it. Returns true if ThingSpeak stored it. */
    public boolean publishOnce() {
        String body = formBody(writeKey, readings.get());
        String reply;
        try {
            reply = sender.post(ENDPOINT, body);
        } catch (IOException e) {
            failed.incrementAndGet();
            LOG.log(System.Logger.Level.WARNING, "ThingSpeak upload failed: " + e.getMessage());
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failed.incrementAndGet();
            return false;
        }
        String entry = reply == null ? "" : reply.trim();
        if (entry.isEmpty() || entry.equals("0")) {
            failed.incrementAndGet();
            LOG.log(System.Logger.Level.WARNING,
                "ThingSpeak rejected the update (check the write key and the 15 second limit)");
            return false;
        }
        published.incrementAndGet();
        return true;
    }

    /** Uploads ThingSpeak accepted. */
    public long publishedCount() {
        return published.get();
    }

    /** Uploads that failed or were rejected. */
    public long failedCount() {
        return failed.get();
    }

    public Duration interval() {
        return interval;
    }

    @Override
    public void close() {
        timer.shutdownNow();
    }

    /** Builds "api_key=...&field1=...&field2=..." and leaves out unknown (NaN) values. */
    static String formBody(String writeKey, NodeTelemetry.Sample sample) {
        StringBuilder body = new StringBuilder("api_key=").append(URLEncoder.encode(writeKey, StandardCharsets.UTF_8));
        double[] fields = sample.fields();
        for (int i = 0; i < fields.length; i++) {
            if (Double.isNaN(fields[i]) || Double.isInfinite(fields[i])) {
                continue;
            }
            body.append("&field").append(i + 1).append('=').append(format(fields[i]));
        }
        return body.toString();
    }

    /** Whole numbers without decimals, everything else to two decimals, always with a dot. */
    static String format(double value) {
        if (value == Math.rint(value) && Math.abs(value) < 1e15) {
            return Long.toString((long) value);
        }
        return String.format(Locale.ROOT, "%.2f", value);
    }

    /** The real sender: one HTTPS POST with a 10 second timeout. */
    public static Sender httpSender() {
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        return (endpoint, formBody) -> {
            HttpRequest request = HttpRequest.newBuilder(endpoint)
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(formBody))
                .build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new IOException("HTTP " + response.statusCode());
            }
            return response.body();
        };
    }
}
