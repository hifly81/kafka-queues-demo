package com.example.queuesdemo;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

public class CompareResults {

    public static void main(String[] args) throws IOException {
        long classic = readDuration("classic-summary.log");
        long queue   = readDuration("queue-summary.log");

        System.out.println("Classic duration: " + classic + " ms");
        System.out.println("Queue   duration: " + queue   + " ms");

        if (classic <= 0 || queue <= 0) {
            System.out.println("One of the durations is zero/invalid; check logs.");
            return;
        }

        if (classic < queue) {
            System.out.println("Winner: classic consumers (faster).");
        } else if (queue < classic) {
            System.out.println("Winner: Kafka Queue (share consumers, faster).");
        } else {
            System.out.println("Result: tie.");
        }
    }

    private static long readDuration(String file) throws IOException {
        Path p = Path.of(file);
        if (!Files.exists(p)) {
            System.out.println("File not found: " + file);
            return 0L;
        }
        List<String> lines = Files.readAllLines(p);
        if (lines.isEmpty()) {
            return 0L;
        }
        String last = lines.get(lines.size() - 1).trim();
        int idx = last.lastIndexOf("durationMs=");
        if (idx < 0) return 0L;
        String num = last.substring(idx + "durationMs=".length()).trim();
        try {
            return Long.parseLong(num);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }
}