package com.example.queuesdemo;

import java.io.FileInputStream;
import java.io.IOException;
import java.util.Properties;

public final class DemoConfig {

    private static Properties properties = null;

    private static final String DEFAULT_BOOTSTRAP = "localhost:9092";
    private static final String DEFAULT_TOPIC = "queues-demo-topic";
    private static final long   DEFAULT_NUM_RECORDS = 10000L;

    private static final String KEY_BOOTSTRAP  = "bootstrap.servers";
    private static final String KEY_TOPIC      = "topic";
    private static final String KEY_NUM_RECORDS = "num.records";

    public static final String HEADER_TYPE = "demo-type";
    public static final String TYPE_DATA   = "DATA";

    public final String bootstrap;
    public final String topic;
    public final long numRecords;

    private DemoConfig(String bootstrap, String topic, long numRecords) {
        this.bootstrap = bootstrap;
        this.topic = topic;
        this.numRecords = numRecords;
    }

    public static DemoConfig load(String[] args) {
        Properties p = new Properties();

        if (args != null && args.length > 0) {
            String path = args[0];
            try (FileInputStream in = new FileInputStream(path)) {
                p.load(in);
                System.out.println("Loaded config from " + path);
            } catch (IOException e) {
                System.err.println("Could not read properties file " + path +
                        " – using defaults. Error: " + e.getMessage());
            }
        } else {
            System.out.println("No properties file provided – using defaults.");
        }

        String bootstrap = p.getProperty(KEY_BOOTSTRAP, DEFAULT_BOOTSTRAP);
        String topic     = p.getProperty(KEY_TOPIC, DEFAULT_TOPIC);

        long numRecords = DEFAULT_NUM_RECORDS;
        String numStr = p.getProperty(KEY_NUM_RECORDS);
        if (numStr != null) {
            try {
                numRecords = Long.parseLong(numStr);
            } catch (NumberFormatException e) {
                System.err.println("Invalid num.records='" + numStr +
                        "', using default " + DEFAULT_NUM_RECORDS);
            }
        }

        properties = p;

        return new DemoConfig(bootstrap, topic, numRecords);
    }

    public static Properties getProperties() {
        return properties;
    }
}