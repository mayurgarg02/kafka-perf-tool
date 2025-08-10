package com.mg.perf.cli;

import com.mg.perf.runner.*;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

@Command(
        name = "kafka-perf-tool",
        description = "Kafka Performance Testing Tool (produce / consume / rtt / echo)",
        mixinStandardHelpOptions = true,
        subcommands = {
                PerfTool.Produce.class,
                PerfTool.Consume.class,
                PerfTool.Rtt.class,
                PerfTool.Echo.class
        }
)
public class PerfTool implements Runnable {
    public static void main(String[] args) {
        System.exit(new CommandLine(new PerfTool()).execute(args));
    }
    @Override public void run() { CommandLine.usage(this, System.out); }

    @Command(name="produce", description="Producer throughput/latency test")
    static class Produce implements Runnable {
        @Option(names="--brokers", required=true) String brokers;
        @Option(names="--topic", required=true) String topic;
        @Option(names="--count") Long count;
        @Option(names="--duration") String duration; // e.g., 30s, 2m
        @Option(names="--payload-bytes", defaultValue="512") int payloadBytes;
        @Option(names="--rate", description="messages/sec (0 = max)", defaultValue="0") int ratePerSec;
        @Option(names="--concurrency", defaultValue="1") int concurrency;
        @Option(names="--acks", defaultValue="all") String acks; // 0,1,all
        @Option(names="--compression", defaultValue="lz4") String compression; // none,gzip,snappy,lz4,zstd
        @Option(names="--linger-ms", defaultValue="0") int lingerMs;
        @Option(names="--batch-size", defaultValue="65536") int batchSize;
        @Option(names="--idempotence", defaultValue="true") boolean idempotence;
        @Option(names="--report") String reportPath; // json or csv
        @Option(names="--warmup-sec", defaultValue="3") int warmupSec;

        public void run() {
            new ProducerRunner(brokers, topic, count, duration, payloadBytes, ratePerSec, concurrency,
                    acks, compression, lingerMs, batchSize, idempotence, reportPath, warmupSec).run();
        }
    }

    @Command(name="consume", description="Consumer throughput and (optional) end-to-end latency if payload includes timestamps")
    static class Consume implements Runnable {
        @Option(names="--brokers", required=true) String brokers;
        @Option(names="--topic", required=true) String topic;
        @Option(names="--group", defaultValue="perf-consumer") String groupId;
        @Option(names="--duration", required=true) String duration; // e.g., 60s
        @Option(names="--concurrency", defaultValue="1") int concurrency;
        @Option(names="--report") String reportPath;

        public void run() {
            new ConsumerRunner(brokers, topic, groupId, duration, concurrency, reportPath).run();
        }
    }

    @Command(name="echo", description="Echo service (consume request topic and re-publish to response topic)")
    static class Echo implements Runnable {
        @Option(names="--brokers", required=true) String brokers;
        @Option(names="--in", required=true) String inTopic;
        @Option(names="--out", required=true) String outTopic;
        @Option(names="--group", defaultValue="perf-echo") String groupId;
        public void run() {
            new EchoService(brokers, inTopic, outTopic, groupId).run();
        }
    }

    @Command(name="rtt", description="Round-trip test: send to req topic and expect response on resp topic")
    static class Rtt implements Runnable {
        @Option(names="--brokers", required=true) String brokers;
        @Option(names="--req-topic", required=true) String reqTopic;
        @Option(names="--resp-topic", required=true) String respTopic;
        @Option(names="--count", required=true) long count;
        @Option(names="--payload-bytes", defaultValue="256") int payloadBytes;
        @Option(names="--report") String reportPath;

        public void run() {
            new RttRunner(brokers, reqTopic, respTopic, count, payloadBytes, reportPath).run();
        }
    }
}
