package com.example.queuesdemo;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.header.internals.RecordHeader;

import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.ExecutionException;


public class DemoProducer {

    public static void main(String[] args) throws Exception {
        DemoConfig cfg = DemoConfig.load(args);
        Properties props = DemoConfig.getProperties();

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG,
                "org.apache.kafka.clients.producer.RoundRobinPartitioner");
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        System.out.println("Started, going to write "  + cfg.numRecords + " records to topic " + cfg.topic);
        System.out.println("Dump properties: "  + props);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {

            // START marker
            sendWithType(producer, cfg.topic, "START", "start");

            // DATA records
            for (long i = 1; i < cfg.numRecords - 1; i++) {
                String value = "record-" + i;
                sendWithType(producer, cfg.topic, "DATA", value);

                System.out.println("Record written "  + value);
            }

            // END marker
            sendWithType(producer, cfg.topic, "END", "end");
        }

        System.out.println("Produced " + cfg.numRecords + " records to topic " + cfg.topic);
    }

    private static void sendWithType(KafkaProducer<String, String> producer,
                                     String topic,
                                     String type,
                                     String value)
            throws ExecutionException, InterruptedException {

        ProducerRecord<String, String> rec =
                new ProducerRecord<>(topic, null, value);

        rec.headers().add(new RecordHeader(
                DemoConfig.HEADER_TYPE,
                type.getBytes(StandardCharsets.UTF_8)
        ));

        producer.send(rec).get();
    }
}