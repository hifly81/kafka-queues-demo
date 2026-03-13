package com.example.queuesdemo;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;

import static com.example.queuesdemo.DemoConfig.*;

public final class HeaderUtil {

    public static String getType(ConsumerRecord<String, String> record) {
        Header h = record.headers().lastHeader(HEADER_TYPE);
        if (h == null) {
            return TYPE_DATA;
        }
        return new String(h.value(), StandardCharsets.UTF_8);
    }

    private HeaderUtil() {}
}