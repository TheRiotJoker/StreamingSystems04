package com.streamingsys.util;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import static java.nio.charset.StandardCharsets.UTF_8;

public class Utilities {
	public static String getHeader(ConsumerRecord<String, String> consumerRecord, String key) {
		Header h = consumerRecord.headers().lastHeader(key);
		return h == null ? null : new String(h.value(), UTF_8);
	}
}
