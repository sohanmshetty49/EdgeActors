package com.northeastern.cs5010.telemetry;

import com.northeastern.cs5010.migration.AutoMigrator;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.function.DoubleSupplier;

/**
 * Reads the health of the machine a node runs on: CPU temperature, CPU load
 * and memory use.
 *
 * <p>On the Raspberry Pi the temperature comes from the kernel's thermal zone
 * and memory from {@code /proc/meminfo}. On a machine without those files,
 * such as a Mac, the temperature is reported as unknown (NaN) and memory falls
 * back to what the JVM can see, so the same node runs everywhere.
 */
public final class SystemStats {

    /** Below this the Pi is comfortable. */
    public static final double WARM_CELSIUS = 60.0;

    /** At or above this the Pi 4 starts to slow itself down to cool off. */
    public static final double HOT_CELSIUS = 80.0;

    private final Path thermalZone;
    private final Path meminfo;
    private final DoubleSupplier cpuLoad;

    /** Reads the real files of a Linux machine and the JVM's CPU load. */
    public SystemStats() {
        this(Path.of("/sys/class/thermal/thermal_zone0/temp"), Path.of("/proc/meminfo"),
            AutoMigrator::systemCpuLoad);
    }

    /** Tests pass their own files and a fake CPU load from 0 to 1. */
    SystemStats(Path thermalZone, Path meminfo, DoubleSupplier cpuLoad) {
        this.thermalZone = Objects.requireNonNull(thermalZone, "thermalZone");
        this.meminfo = Objects.requireNonNull(meminfo, "meminfo");
        this.cpuLoad = Objects.requireNonNull(cpuLoad, "cpuLoad");
    }

    /** CPU temperature in degrees Celsius, or NaN if this machine does not report it. */
    public double cpuTemperatureCelsius() {
        try {
            String raw = Files.readString(thermalZone, StandardCharsets.UTF_8).trim();
            // The kernel reports thousandths of a degree, for example 48312 for 48.3 C.
            return Long.parseLong(raw) / 1000.0;
        } catch (IOException | NumberFormatException e) {
            return Double.NaN;
        }
    }

    /** CPU load as a percentage from 0 to 100. */
    public double cpuLoadPercent() {
        double load = cpuLoad.getAsDouble();
        if (Double.isNaN(load) || load < 0) {
            return 0;
        }
        return Math.min(1, load) * 100;
    }

    /** Memory in use as a percentage from 0 to 100, or NaN if it cannot be read. */
    public double memoryUsedPercent() {
        double fromProc = memoryFromProc();
        return Double.isNaN(fromProc) ? memoryFromJvm() : fromProc;
    }

    private double memoryFromProc() {
        try {
            List<String> lines = Files.readAllLines(meminfo, StandardCharsets.UTF_8);
            long total = -1;
            long available = -1;
            for (String line : lines) {
                if (line.startsWith("MemTotal:")) {
                    total = kilobytes(line);
                } else if (line.startsWith("MemAvailable:")) {
                    available = kilobytes(line);
                }
            }
            if (total <= 0 || available < 0) {
                return Double.NaN;
            }
            return (total - available) * 100.0 / total;
        } catch (IOException | NumberFormatException e) {
            return Double.NaN;
        }
    }

    /** A meminfo line looks like "MemTotal:        3884172 kB". */
    private static long kilobytes(String line) {
        String[] parts = line.trim().split("\\s+");
        return Long.parseLong(parts[1]);
    }

    private static double memoryFromJvm() {
        OperatingSystemMXBean os = ManagementFactory.getOperatingSystemMXBean();
        if (os instanceof com.sun.management.OperatingSystemMXBean sun) {
            long total = sun.getTotalMemorySize();
            long free = sun.getFreeMemorySize();
            if (total > 0) {
                return (total - free) * 100.0 / total;
            }
        }
        return Double.NaN;
    }

    /**
     * Turns a temperature into a simple health code: 0 is OK (below 60 C),
     * 1 is warm (60 to 80 C), 2 is hot (80 C and above), and NaN when the
     * temperature is unknown.
     */
    public static double healthCode(double celsius) {
        if (Double.isNaN(celsius)) {
            return Double.NaN;
        }
        if (celsius < WARM_CELSIUS) {
            return 0;
        }
        return celsius < HOT_CELSIUS ? 1 : 2;
    }
}
