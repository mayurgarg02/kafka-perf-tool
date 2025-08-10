package com.mg.perf.runner;

import com.mg.perf.metrics.LatencyStats;
import com.mg.perf.util.KafkaProps;
import com.mg.perf.util.Payloads;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class RttRunner {
    private final String brokers, reqTopic, respTopic, reportPath;
    private final long count;
    private final int payloadBytes;

    public RttRunner(String brokers, String reqTopic, String respTopic, long count, int payloadBytes, String reportPath) {
        this.brokers = brokers; this.reqTopic = reqTopic; this.respTopic = respTopic;
        this.count = count; this.payloadBytes = payloadBytes; this.reportPath = reportPath;
    }

    public void run() {
        System.out.printf("Starting RTT: brokers=%s req=%s resp=%s count=%d payload=%dB%n",
                brokers, reqTopic, respTopic, count, payloadBytes);

        Properties pprops = KafkaProps.baseProducer(brokers, "all", "lz4", 0, 65536, true);
        Properties cprops = KafkaProps.baseConsumer(brokers, "perf-rtt-" + System.currentTimeMillis());

        try (KafkaProducer<String, byte[]> prod = new KafkaProducer<>(pprops);
             KafkaConsumer<String, byte[]> cons = new KafkaConsumer<>(cprops)) {

            cons.subscribe(Collections.singletonList(respTopic));

            Map<String, Long> inflight = new ConcurrentHashMap<>();
            LatencyStats lat = new LatencyStats();

            long sent = 0;
            long received = 0;
            long start = System.currentTimeMillis();

            // fire a few first so consumer has something to poll
            for (; sent < Math.min(count, 100); sent++) {
                String key = Payloads.newKey();
                long now = System.nanoTime();
                inflight.put(key, now);
                prod.send(new ProducerRecord<>(reqTopic, key, Payloads.build(payloadBytes, sent, now)));
            }

            while (received < count) {
                // keep sending until count reached
                if (sent < count) {
                    String key = Payloads.newKey();
                    long now = System.nanoTime();
                    inflight.put(key, now);
                    prod.send(new ProducerRecord<>(reqTopic, key, Payloads.build(payloadBytes, sent, now)));
                    sent++;
                }

                ConsumerRecords<String, byte[]> recs = cons.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, byte[]> r : recs) {
                    String key = r.key();
                    Long t0 = inflight.remove(key);
                    if (t0 != null) {
                        long ns = System.nanoTime() - t0;
                        lat.record(ns);
                        received++;
                    }
                }
            }
            long elapsed = System.currentTimeMillis() - start;
            System.out.println("\n=== RTT RESULTS ===");
            System.out.printf("round-trips=%d, elapsed=%d ms, throughput=%.2f rtt/s%n",
                    received, elapsed, received * 1000.0 / elapsed);
            System.out.println("rtt latency: " + lat.summary());
            // (Optional) write report file…
        }
    }
}
