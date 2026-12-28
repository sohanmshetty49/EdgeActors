package com.northeastern.cs5010.telemetry;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads the overload risk that the MATLAB model in ThingSpeak writes to the
 * predictions channel, so the node can migrate before it is overloaded.
 *
 * <p>It polls field 1 of the channel's latest entry. Each new entry is handed
 * out once by {@link #takeNewRisk()}, so one prediction leads to at most one
 * migration. The entry that is already there when the node starts is only
 * remembered, never acted on, because it may be old.
 */
public final class ThingSpeakPrediction implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(ThingSpeakPrediction.class.getName());
    private static final Pattern ENTRY_ID = Pattern.compile("\"entry_id\"\\s*:\\s*(\\d+)");
    private static final Pattern FIELD1 = Pattern.compile("\"field1\"\\s*:\\s*\"([^\"]*)\"");

    /** Fetches a URL and returns its body. Tests pass a fake. */
    @FunctionalInterface
    public interface Fetcher {
        String get(URI uri) throws IOException, InterruptedException;
    }

    /** One prediction: the channel's entry number and the risk in percent. */
    public record Entry(long id, double riskPercent) {
    }

    private final URI uri;
    private final Duration every;
    private final Fetcher fetcher;
    private final ScheduledExecutorService timer;
    private long lastSeenId = -1;
    private boolean primed;
    private Double pending;
    private double latest = Double.NaN;
    private boolean started;

    public ThingSpeakPrediction(long channelId, String readKey, Duration every, Fetcher fetcher) {
        if (channelId <= 0) {
            throw new IllegalArgumentException("channel id must be positive");
        }
        this.every = Objects.requireNonNull(every, "every");
        if (every.isZero() || every.isNegative()) {
            throw new IllegalArgumentException("poll interval must be positive");
        }
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher");
        this.uri = uri(channelId, readKey);
        this.timer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "thingspeak-prediction");
            t.setDaemon(true);
            return t;
        });
    }

    static URI uri(long channelId, String readKey) {
        String base = "https://api.thingspeak.com/channels/" + channelId + "/fields/1/last.json";
        if (readKey == null || readKey.isBlank()) {
            return URI.create(base);
        }
        return URI.create(base + "?api_key=" + URLEncoder.encode(readKey, StandardCharsets.UTF_8));
    }

    /** Starts polling: once right away, then at the interval. */
    public synchronized void start() {
        if (started) {
            return;
        }
        started = true;
        timer.scheduleWithFixedDelay(this::pollQuietly, 0, every.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void pollQuietly() {
        try {
            poll();
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "could not read the ThingSpeak prediction", e);
        }
    }

    /** Fetches the latest prediction once. Returns true if it was new. */
    public boolean poll() {
        String body;
        try {
            body = fetcher.get(uri);
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "could not read the ThingSpeak prediction: " + e.getMessage());
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        Optional<Entry> entry = parse(body);
        if (entry.isEmpty()) {
            return false;
        }
        return offer(entry.get());
    }

    private synchronized boolean offer(Entry entry) {
        latest = entry.riskPercent();
        if (entry.id() <= lastSeenId) {
            return false;
        }
        lastSeenId = entry.id();
        if (!primed) {
            // Whatever was there before this node started may be stale: remember it, do not act on it.
            primed = true;
            return false;
        }
        pending = entry.riskPercent();
        return true;
    }

    /** The newest prediction not handed out yet, once; empty if there is none. */
    public synchronized OptionalDouble takeNewRisk() {
        if (pending == null) {
            return OptionalDouble.empty();
        }
        double risk = pending;
        pending = null;
        return OptionalDouble.of(risk);
    }

    /** The most recent risk seen, or NaN before the first successful read. */
    public synchronized double latestRisk() {
        return latest;
    }

    @Override
    public void close() {
        timer.shutdownNow();
    }

    /** Reads {"entry_id":12,"field1":"82.5",...}; empty when either is missing or not a number. */
    static Optional<Entry> parse(String json) {
        if (json == null) {
            return Optional.empty();
        }
        Matcher id = ENTRY_ID.matcher(json);
        Matcher risk = FIELD1.matcher(json);
        if (!id.find() || !risk.find()) {
            return Optional.empty();
        }
        try {
            double value = Double.parseDouble(risk.group(1).trim());
            if (!Double.isFinite(value)) {
                return Optional.empty();
            }
            return Optional.of(new Entry(Long.parseLong(id.group(1)), value));
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    /** The real fetcher: one HTTPS GET with a 10 second timeout. */
    public static Fetcher httpFetcher() {
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        return uri -> {
            HttpRequest request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10)).GET().build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new IOException("HTTP " + response.statusCode());
            }
            return response.body();
        };
    }
}
