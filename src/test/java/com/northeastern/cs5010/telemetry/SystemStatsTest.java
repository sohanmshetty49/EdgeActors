package com.northeastern.cs5010.telemetry;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/** Reading the Pi's temperature, memory and CPU load, and the health code. */
class SystemStatsTest {

    private static Path file(String content) throws Exception {
        Path p = Files.createTempFile("systemstats", ".txt");
        Files.writeString(p, content);
        p.toFile().deleteOnExit();
        return p;
    }

    private static final Path MISSING = Path.of("/no/such/file");

    @Test
    void readsTemperatureFromTheThermalZone() throws Exception {
        SystemStats stats = new SystemStats(file("48312\n"), MISSING, () -> 0);
        assertEquals(48.312, stats.cpuTemperatureCelsius(), 1e-9);
    }

    @Test
    void unknownTemperatureIsNaN() throws Exception {
        assertTrue(Double.isNaN(new SystemStats(MISSING, MISSING, () -> 0).cpuTemperatureCelsius()));
        assertTrue(Double.isNaN(new SystemStats(file("hot"), MISSING, () -> 0).cpuTemperatureCelsius()));
    }

    @Test
    void readsMemoryFromMeminfo() throws Exception {
        Path meminfo = file("MemTotal:        4000000 kB\nMemFree:          500000 kB\n"
            + "MemAvailable:    1000000 kB\nBuffers:           10000 kB\n");
        assertEquals(75.0, new SystemStats(MISSING, meminfo, () -> 0).memoryUsedPercent(), 1e-9);
    }

    @Test
    void memoryFallsBackToTheJvmWithoutMeminfo() throws Exception {
        for (Path meminfo : new Path[] {MISSING, file("MemTotal: 4000000 kB\n"), file("MemTotal: lots kB\n")}) {
            double used = new SystemStats(MISSING, meminfo, () -> 0).memoryUsedPercent();
            assertTrue(Double.isNaN(used) || (used >= 0 && used <= 100), "got " + used);
        }
    }

    @Test
    void cpuLoadIsAPercentageClampedToTheValidRange() {
        assertEquals(42.0, new SystemStats(MISSING, MISSING, () -> 0.42).cpuLoadPercent(), 1e-9);
        assertEquals(100.0, new SystemStats(MISSING, MISSING, () -> 1.5).cpuLoadPercent(), 1e-9);
        assertEquals(0.0, new SystemStats(MISSING, MISSING, () -> -1).cpuLoadPercent(), 1e-9);
        assertEquals(0.0, new SystemStats(MISSING, MISSING, () -> Double.NaN).cpuLoadPercent(), 1e-9);
    }

    @Test
    void healthCodeFollowsTheTemperatureBands() {
        assertEquals(0, SystemStats.healthCode(45));
        assertEquals(0, SystemStats.healthCode(59.9));
        assertEquals(1, SystemStats.healthCode(60));
        assertEquals(1, SystemStats.healthCode(79.9));
        assertEquals(2, SystemStats.healthCode(80));
        assertEquals(2, SystemStats.healthCode(85));
        assertTrue(Double.isNaN(SystemStats.healthCode(Double.NaN)));
    }

    @Test
    void realMachineReadingsAreInRange() {
        SystemStats stats = new SystemStats();
        double load = stats.cpuLoadPercent();
        assertTrue(load >= 0 && load <= 100, "got " + load);
        double used = stats.memoryUsedPercent();
        assertTrue(Double.isNaN(used) || (used >= 0 && used <= 100), "got " + used);
        stats.cpuTemperatureCelsius();
    }
}
