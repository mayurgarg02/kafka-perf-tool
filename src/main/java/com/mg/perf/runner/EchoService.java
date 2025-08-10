package com.mg.perf.runner;

import com.mg.perf.util.KafkaProps;
import com.mg.perf.util.Payloads;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class EchoService implements Runnable {
    private final String brokers, inTopic, outTopic, groupId;

    public EchoService(String brokers, String inTopic, String outTopic, String groupId) {
        this.brokers = brokers; this.inTopic = inTopic; this.outTopic = outTopic; this.groupId = groupId;
    }

    @Override public void run() {
        Properties cprops = KafkaProps.baseConsumer(brokers, groupId);
        Properties pprops = KafkaProps.baseProducer(brokers, "1", "lz4", 0, 16384, false);

        try (KafkaConsumer<String, byte[]> c = new KafkaConsumer<>(cprops);
             KafkaProducer<String, byte[]> p = new KafkaProducer<>(pprops)) {

            c.subscribe(Collections.singletonList(inTopic));
            System.out.printf("EchoService listening on %s, echoing to %s%n", inTopic, outTopic);

            while (true) {
                ConsumerRecords<String, byte[]> recs = c.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, byte[]> r : recs) {
                    ProducerRecord<String, byte[]> out = new ProducerRecord<>(outTopic, r.key(),
                            Payloads.cloneValue(r.value()));
                    p.send(out);
                }
            }
        }
    }
}
