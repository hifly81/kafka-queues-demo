package com.example.queuesdemo;

import org.apache.kafka.clients.consumer.*;

import java.io.FileWriter;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

import static com.example.queuesdemo.HeaderUtil.getType;

public class ClassicScenario {

    public static void main(String[] args) throws Exception {
        DemoConfig cfg = DemoConfig.load(args);

        String groupId = "classic-group";
        int numConsumers = cfg.numConsumers;

        AtomicLong firstTs = new AtomicLong(0L);
        AtomicLong lastTs  = new AtomicLong(0L);
        CountDownLatch doneLatch = new CountDownLatch(1);

        FileWriter[] logs = new FileWriter[numConsumers];
        for (int i = 0; i < numConsumers; i++) {
            logs[i] = new FileWriter("classic-consumer-" + i + ".log", true);
        }

        for (int i = 0; i < numConsumers; i++) {
            final int id = i;
            new Thread(
                    () -> runClassicConsumer(
                            cfg,
                            groupId,
                            "classic-consumer-" + id,
                            firstTs,
                            lastTs,
                            doneLatch,
                            logs[id]),
                    "classic-" + i
            ).start();
        }

        doneLatch.await();

        long start = firstTs.get();
        long end   = lastTs.get();
        long durationMs = end - start;

        try (FileWriter summary = new FileWriter("classic-summary.log", true)) {
            summary.write("Classic scenario: start=" + start +
                    " end=" + end +
                    " durationMs=" + durationMs + "\n");
        }

        System.out.println("Classic duration: " + durationMs + " ms");
    }

    private static void runClassicConsumer(
                                           DemoConfig cfg,
                                           String groupId,
                                           String name,
                                           AtomicLong firstTs,
                                           AtomicLong lastTs,
                                           CountDownLatch doneLatch,
                                           FileWriter logWriter) {
        Properties props = DemoConfig.getProperties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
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

                    if ("START".equals(type)) {
                        logWriter.write(name + " saw START at " + now +
                                " partition=" + rec.partition() +
                                " offset=" + rec.offset() + "\n");
                        logWriter.flush();
                        firstTs.compareAndSet(0L, now);
                    } else if ("END".equals(type)) {
                        logWriter.write(name + " saw END at " + now +
                                " partition=" + rec.partition() +
                                " offset=" + rec.offset() + "\n");
                        logWriter.flush();
                        lastTs.compareAndSet(0L, now);
                    }

                    if (firstTs.get() != 0L && lastTs.get() != 0L) {
                        doneLatch.countDown();
                        return;
                    }
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            try { logWriter.close(); } catch (IOException ignored) {}
        }
    }
}