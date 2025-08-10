package com.mg.perf.runner;

import com.mg.perf.metrics.LatencyStats;
import com.mg.perf.util.KafkaProps;
import com.mg.perf.util.Payloads;
import org.apache.kafka.clients.producer.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

public class ProducerRunner {
    private final String brokers, topic, acks, compression, reportPath;
    private final Long count;
    private final String durationStr;
    private final int payloadBytes, ratePerSec, concurrency, lingerMs, batchSize, warmupSec;
    private final boolean idempotence;

    public ProducerRunner(String brokers, String topic, Long count, String durationStr, int payloadBytes,
                          int ratePerSec, int concurrency, String acks, String compression,
                          int lingerMs, int batchSize, boolean idempotence, String reportPath, int warmupSec) {
        this.brokers = brokers; this.topic = topic; this.count = count; this.durationStr = durationStr;
        this.payloadBytes = payloadBytes; this.ratePerSec = ratePerSec; this.concurrency = concurrency;
        this.acks = acks; this.compression = compression; this.lingerMs = lingerMs; this.batchSize = batchSize;
        this.idempotence = idempotence; this.reportPath = reportPath; this.warmupSec = warmupSec;
    }

    public void run() {
        long totalToSend = (count != null) ? count : Long.MAX_VALUE;
        long durationMillis = (durationStr != null) ? parseDurationMillis(durationStr) : Long.MAX_VALUE;

        System.out.printf("Starting PRODUCER: brokers=%s topic=%s count=%s duration=%s payload=%dB rate=%d/s conc=%d acks=%s comp=%s linger=%dms batch=%d idemp=%s warmup=%ds%n",
                brokers, topic, (count==null?"∞":count), (durationStr==null?"∞":durationStr),
                payloadBytes, ratePerSec, concurrency, acks, compression, lingerMs, batchSize, idempotence, warmupSec);

        Properties props = KafkaProps.baseProducer(brokers, acks, compression, lingerMs, batchSize, idempotence);
        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        List<Future<ProducerStats>> futures = new ArrayList<>();

        long start = System.currentTimeMillis();
        long deadline = (durationMillis == Long.MAX_VALUE) ? Long.MAX_VALUE : start + durationMillis;
        long perThread = (totalToSend == Long.MAX_VALUE) ? Long.MAX_VALUE : totalToSend / concurrency;
        for (int i=0;i<concurrency;i++) {
            futures.add(pool.submit(new ProducerWorker(props, topic, perThread, payloadBytes, ratePerSec, deadline, warmupSec)));
        }
        pool.shutdown();
        try { pool.awaitTermination((durationMillis==Long.MAX_VALUE?365:durationMillis/1000)+600, TimeUnit.SECONDS); } catch (InterruptedException ignored) {}

        long totalSent = 0;
        long totalBytes = 0;
        LatencyStats latency = new LatencyStats();
        for (Future<ProducerStats> f: futures) {
            try {
                ProducerStats s = f.get();
                totalSent += s.sent;
                totalBytes += s.bytes;
                // merge latency by re-recording summary buckets (approx): we only re-record mins
                for (long v : s.latencySamplesNanos) latency.record(v);
            } catch (Exception e) { e.printStackTrace(); }
        }
        long elapsedMs = Math.max(1, System.currentTimeMillis() - start);
        double msgPerSec = (totalSent * 1000.0) / elapsedMs;
        double mbPerSec = (totalBytes / (1024.0*1024.0)) * 1000.0 / elapsedMs;

        System.out.println("\n=== PRODUCER RESULTS ===");
        System.out.printf("sent=%d msgs, bytes=%.2f MB, elapsed=%d ms%n", totalSent, totalBytes/(1024.0*1024.0), elapsedMs);
        System.out.printf("throughput: %.2f msgs/s, %.2f MB/s%n", msgPerSec, mbPerSec);
        System.out.println("ack latency: " + latency.summary());
        // (Optional) write JSON/CSV reportPath…
    }

    static class ProducerWorker implements Callable<ProducerStats> {
        private final Producer<String, byte[]> producer;
        private final String topic;
        private final long toSend;
        private final int payloadBytes;
        private final int ratePerSec;
        private final long deadlineMs;
        private final int warmupSec;

        ProducerWorker(Properties props, String topic, long toSend, int payloadBytes, int ratePerSec, long deadlineMs, int warmupSec) {
            this.producer = new KafkaProducer<>(props);
            this.topic = topic; this.toSend = toSend; this.payloadBytes = payloadBytes;
            this.ratePerSec = ratePerSec; this.deadlineMs = deadlineMs; this.warmupSec = warmupSec;
        }

        @Override public ProducerStats call() {
            ProducerStats stats = new ProducerStats();
            LatencyStats warm = new LatencyStats();
            LatencyStats hot = new LatencyStats();

            long sent = 0;
            long startMs = System.currentTimeMillis();
            long warmUntil = startMs + warmupSec * 1000L;
            long nextTick = startMs + 1000;
            long perTick = (ratePerSec <= 0) ? Long.MAX_VALUE : ratePerSec;

            while (sent < toSend && System.currentTimeMillis() < deadlineMs) {
                long seq = stats.seq.incrementAndGet();
                long sendNanos = System.nanoTime();
                byte[] payload = Payloads.build(payloadBytes, seq, sendNanos);

                ProducerRecord<String, byte[]> rec = new ProducerRecord<>(topic, Payloads.newKey(), payload);
                long before = System.nanoTime();
                try {
                    producer.send(rec, (md, ex) -> {
                        long ackNs = System.nanoTime() - before;
                        if (System.currentTimeMillis() < warmUntil) warm.record(ackNs);
                        else hot.record(ackNs);
                    });
                } catch (Exception e) {
                    e.printStackTrace();
                }
                stats.bytes += payload.length;
                sent++;
                stats.sent = sent;

                if (ratePerSec > 0) {
                    if (sent % perTick == 0) {
                        long sleep = nextTick - System.currentTimeMillis();
                        if (sleep > 0) {
                            try { Thread.sleep(sleep); } catch (InterruptedException ignored) {}
                        }
                        nextTick += 1000;
                    }
                }
            }
            producer.flush();
            producer.close(Duration.ofSeconds(5));

            // Export some latency samples by reading histogram percentiles into vector
            stats.addLatencySampleNanos((long)(hot.p50Ms()*1_000_000));
            stats.addLatencySampleNanos((long)(hot.p95Ms()*1_000_000));
            stats.addLatencySampleNanos((long)(hot.p99Ms()*1_000_000));
            return stats;
        }
    }

    static class ProducerStats {
        volatile long sent = 0;
        volatile long bytes = 0;
        final AtomicLong seq = new AtomicLong();
        final List<Long> latencySamplesNanos = new ArrayList<>();
        void addLatencySampleNanos(long ns) { latencySamplesNanos.add(ns); }
    }

    private static long parseDurationMillis(String s) {
        s = s.trim().toLowerCase();
        if (s.endsWith("ms")) return Long.parseLong(s.substring(0, s.length()-2));
        if (s.endsWith("s")) return Long.parseLong(s.substring(0, s.length()-1)) * 1000L;
        if (s.endsWith("m")) return Long.parseLong(s.substring(0, s.length()-1)) * 60_000L;
        if (s.endsWith("h")) return Long.parseLong(s.substring(0, s.length()-1)) * 3_600_000L;
        return Long.parseLong(s);
    }
}
