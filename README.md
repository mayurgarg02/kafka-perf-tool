# Kafka Performance Testing Tool

A small, production-style CLI to measure **producer/consumer throughput** and **latency** for Apache Kafka.  
It can run as a **producer**, **consumer**, **round-trip (RTT)** tester, or an **echo** service for RTT.

## Features
- **Producer test:** msgs/sec, MB/sec, ack latency (avg/p50/p95/p99)
- **Consumer test:** msgs/sec; if payloads contain embedded timestamps, also reports end-to-end latency
- **Round-trip test (RTT):** request→response latency distribution (p50/p95/p99) and rtt/sec
- Configurable **acks**, **compression**, **batch.size**, **linger.ms**, **concurrency**, **payload size**, **message count** or **duration**, and **rate limiting**
- Optional **warm-up** to discard initial spikes
- Self-contained **Docker Compose** for local Kafka

## Quickstart

### 1) Bring up Kafka locally
```bash
docker compose up -d
```

### 2) Build the jar
```bash
mvn -q -DskipTests package
# output: target/kafka-perf-tool-1.0.0-shaded.jar
JAR=target/kafka-perf-tool-1.0.0-shaded.jar
```

### 3) Producer throughput
```bash
java -jar $JAR produce \
  --brokers localhost:9092 \
  --topic perf-in \
  --count 100000 \
  --payload-bytes 512 \
  --acks all \
  --compression lz4 \
  --concurrency 2 \
  --linger-ms 5 \
  --batch-size 65536 \
  --warmup-sec 3
```

### 4) Consumer throughput (+ optional end-to-end latency)
```bash
java -jar $JAR consume \
--brokers localhost:9092 \
--topic perf-in \
--group perf-g1 \
--duration 30s \
--concurrency 2
```

### 5) Round-trip latency (requires echo)
Start the echo:

```bash
java -jar $JAR echo --brokers localhost:9092 --in perf-req --out perf-resp
```
In another terminal, run RTT:

```bash
java -jar $JAR rtt \
--brokers localhost:9092 \
--req-topic perf-req \
--resp-topic perf-resp \
--count 20000 \
--payload-bytes 256
```

### 6) Common Options

--acks : 0|1|all (default all)

--compression : none|gzip|snappy|lz4|zstd (default lz4)

--linger-ms : default 0

--batch-size : default 65536

--concurrency : producer/consumer threads

--rate : producer messages/sec (0 = as fast as possible)

--count or --duration : choose one (producer); --duration required for consumer


### 7) What it measures
Producer: total messages/bytes, msgs/sec, MB/sec, ack latency (avg/p50/p95/p99)

Consumer: total messages, msgs/sec, optional end-to-end latency (if payloads include PERF timestamp)

RTT: request→response throughput (rtt/sec) and latency p50/p95/p99

### 8) Why percentiles?
Average latency hides tail issues. This tool reports p95 and p99 so you can see tail behavior that impacts user experience.

### 9) Notes
Docker Compose sets auto.create.topics.enable=true for convenience.

For secured clusters (SASL/SSL), extend KafkaProps with your security configs.

For reproducible payload sizes, the tool embeds a header with a magic, send nano time, and sequence. The consumer computes latency if that header is present.


### 10) License
Apache 2.0

