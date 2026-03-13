package com.example.queuesdemo;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;

import java.io.FileWriter;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

import static com.example.queuesdemo.HeaderUtil.getType;

public class QueueScenario {

    public static void main(String[] args) throws Exception {
        DemoConfig cfg = DemoConfig.load(args);

        String shareGroup = "queue-share-group";
        int numConsumers = cfg.numSharedConsumers;

        AtomicLong firstTs = new AtomicLong(0L);
        AtomicLong lastTs  = new AtomicLong(0L);
        CountDownLatch doneLatch = new CountDownLatch(1);

        FileWriter[] logs = new FileWriter[numConsumers];
        for (int i = 0; i < numConsumers; i++) {
            logs[i] = new FileWriter("queue-consumer-" + i + ".log", true);
        }

        for (int i = 0; i < numConsumers; i++) {
            final int id = i;
            new Thread(
                    () -> runQueueConsumer(
                            cfg,
                            shareGroup,
                            "queue-consumer-" + id,
                            firstTs,
                            lastTs,
                            doneLatch,
                            logs[id]),
                    "queue-" + i
            ).start();
        }

        doneLatch.await();

        long start = firstTs.get();
        long end   = lastTs.get();
        long durationMs = end - start;

        try (FileWriter summary = new FileWriter("queue-summary.log", true)) {
            summary.write("Queue scenario: start=" + start +
                    " end=" + end +
                    " durationMs=" + durationMs + "\n");
        }

        System.out.println("Queue duration: " + durationMs + " ms");
    }

    private static void runQueueConsumer(DemoConfig cfg,
                                         String shareGroup,
                                         String name,
                                         AtomicLong firstTs,
                                         AtomicLong lastTs,
                                         CountDownLatch doneLatch,
                                         FileWriter logWriter) {

        Properties props = DemoConfig.getProperties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, shareGroup);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("share.acknowledgement.mode", "explicit");

        try (KafkaShareConsumer<String, String> consumer =
                     new KafkaShareConsumer<>(props)) {

            consumer.subscribe(Collections.singletonList(cfg.topic));

            while (true) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(500));

                if (records.isEmpty()) {
                    continue;
                }

                for (ConsumerRecord<String, String> rec : records) {
                    String type = getType(rec);
                    long now = System.currentTimeMillis();

                    System.out.println("Record message "  + rec);

                    // Artificial waiting --> processing
                    try {
                        Thread.sleep(50);      // 50 milliseconds
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();  // restore interrupt flag
                    }

                    try {
                        if ("START".equals(type)) {
                            logWriter.write(name + " saw START at " + now +
                                    " partition=" + rec.partition() +
                                    " offset=" + rec.offset() + "\n");
                            logWriter.flush();
                            firstTs.compareAndSet(0L, now);
                            consumer.acknowledge(rec, AcknowledgeType.ACCEPT);
                        } else if ("END".equals(type)) {
                            logWriter.write(name + " saw END at " + now +
                                    " partition=" + rec.partition() +
                                    " offset=" + rec.offset() + "\n");
                            logWriter.flush();
                            lastTs.compareAndSet(0L, now);
                            consumer.acknowledge(rec, AcknowledgeType.ACCEPT);
                        } else {
                            consumer.acknowledge(rec, AcknowledgeType.ACCEPT);
                        }
                    } catch (Exception e) {
                        consumer.acknowledge(rec, AcknowledgeType.RELEASE);
                    }

                    if (firstTs.get() != 0L && lastTs.get() != 0L) {
                        consumer.commitSync();
                        doneLatch.countDown();
                        return;
                    }
                }

                consumer.commitSync();
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            try { logWriter.close(); } catch (IOException ignored) {}
        }
    }
}