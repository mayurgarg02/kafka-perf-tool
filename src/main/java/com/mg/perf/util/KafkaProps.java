package com.mg.perf.util;

import java.util.Properties;

public class KafkaProps {
    public static Properties baseProducer(String brokers, String acks, String compression,
                                          int lingerMs, int batchSize, boolean idempotence) {
        Properties p = new Properties();
        p.setProperty("bootstrap.servers", brokers);
        p.setProperty("acks", acks);
        p.setProperty("compression.type", compression);
        p.setProperty("linger.ms", Integer.toString(lingerMs));
        p.setProperty("batch.size", Integer.toString(batchSize));
        p.setProperty("enable.idempotence", Boolean.toString(idempotence));
        p.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.setProperty("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        p.setProperty("retries", "2147483647");
        p.setProperty("max.in.flight.requests.per.connection", "5");
        return p;
    }

    public static Properties baseConsumer(String brokers, String groupId) {
        Properties p = new Properties();
        p.setProperty("bootstrap.servers", brokers);
        p.setProperty("group.id", groupId);
        p.setProperty("auto.offset.reset", "earliest");
        p.setProperty("enable.auto.commit", "true");
        p.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.setProperty("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        return p;
    }
}
