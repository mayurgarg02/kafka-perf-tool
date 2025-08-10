package com.mg.perf.runner;

import com.mg.perf.metrics.LatencyStats;
import com.mg.perf.util.KafkaProps;
import com.mg.perf.util.Payloads;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

public class ConsumerRunner {
    private final String brokers, topic, groupId, durationStr, reportPath;
    private final int concurrency;

    public ConsumerRunner(String brokers, String topic, String groupId, String durationStr, int concurrency, String reportPath) {
        this.brokers = brokers; this.topic = topic; this.groupId = groupId; this.durationStr = durationStr;
        this.concurrency = concurrency; this.reportPath = reportPath;
    }

    public void run() {
        long durationMs = parseDurationMillis(durationStr);
        System.out.printf("Starting CONSUMER: brokers=%s topic=%s group=%s duration=%s conc=%d%n",
                brokers, topic, groupId, durationStr, concurrency);

        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        List<Future<Stats>> futures = new ArrayList<>();
        long endAt = System.currentTimeMillis() + durationMs;

        for (int i = 0; i < concurrency; i++) {
            futures.add(pool.submit(new Worker(brokers, topic, groupId + "-" + i, endAt)));
        }
        pool.shutdown();
        try { pool.awaitTermination(durationMs/1000 + 30, TimeUnit.SECONDS); } catch (InterruptedException ignored) {}

        long total = 0;
        LatencyStats lat = new LatencyStats();
        for (Future<Stats> f : futures) {
            try {
                Stats s = f.get();
                total += s.count.get();
                for (long v : s.latSamplesNs) lat.record(v);
            } catch (Exception e) { e.printStackTrace(); }
        }

        double msgPerSec = total * 1000.0 / durationMs;
        System.out.println("\n=== CONSUMER RESULTS ===");
        System.out.printf("received=%d msgs in %d ms (%.2f msgs/s)%n", total, durationMs, msgPerSec);
        if (lat.count() > 0) System.out.println("end-to-end latency: " + lat.summary());
        else System.out.println("end-to-end latency: (payload lacked PERF timestamp; only throughput reported)");
    }

    static class Worker implements Callable<Stats> {
        private final String brokers, topic, groupId;
        private final long endAt;

        Worker(String brokers, String topic, String groupId, long endAt) {
            this.brokers = brokers; this.topic = topic; this.groupId = groupId; this.endAt = endAt;
        }

        @Override public Stats call() {
            Properties props = KafkaProps.baseConsumer(brokers, groupId);
            try (KafkaConsumer<String, byte[]> c = new KafkaConsumer<>(props)) {
                c.subscribe(Collections.singletonList(topic));
                Stats stats = new Stats();
                long[] ts = new long[1];
                long[] seq = new long[1];
                while (System.currentTimeMillis() < endAt) {
                    ConsumerRecords<String, byte[]> recs = c.poll(Duration.ofMillis(200));
                    for (ConsumerRecord<String, byte[]> r : recs) {
                        stats.count.incrementAndGet();
                        if (Payloads.parse(r.value(), ts, seq)) {
                            long now = System.nanoTime();
                            long ns = now - ts[0];
                            stats.latSamplesNs.add(ns);
                        }
                    }
                }
                return stats;
            }
        }
    }

    static class Stats {
        AtomicLong count = new AtomicLong();
        List<Long> latSamplesNs = new ArrayList<>();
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
