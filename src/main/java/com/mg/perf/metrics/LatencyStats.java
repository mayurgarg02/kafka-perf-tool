package com.mg.perf.metrics;

import org.HdrHistogram.Histogram;
import java.util.concurrent.atomic.AtomicLong;

public class LatencyStats {
    private final Histogram hist = new Histogram(3_600_000_000L, 3); // up to 1h in nanos, 3 sig figs
    private final AtomicLong count = new AtomicLong();

    public void record(long nanos) {
        hist.recordValue(nanos);
        count.incrementAndGet();
    }

    public long count() { return count.get(); }
    public double meanMs() { return hist.getMean() / 1_000_000.0; }
    public double p50Ms() { return hist.getValueAtPercentile(50) / 1_000_000.0; }
    public double p95Ms() { return hist.getValueAtPercentile(95) / 1_000_000.0; }
    public double p99Ms() { return hist.getValueAtPercentile(99) / 1_000_000.0; }

    public String summary() {
        return String.format("count=%d, avg=%.3fms, p50=%.3fms, p95=%.3fms, p99=%.3fms",
                count(), meanMs(), p50Ms(), p95Ms(), p99Ms());
    }
}
