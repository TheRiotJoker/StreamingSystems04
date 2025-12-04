package com.streamingsys.events;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamingsys.model.domain.Vehicle;
import org.apache.kafka.clients.consumer.ConsumerConfig;

import java.util.Properties;

public class EventReader {
	private final String topic;
	private final Properties consumerProps;
	private final ObjectMapper mapper = new ObjectMapper();

	public EventReader(String bootstrapServers) {
		this.topic = "lidar-event-store-version-2";
		this.consumerProps = new Properties();
		consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "on-demand-readers"); // expendable group
		consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
		consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
		consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
	}
	
	public Vehicle rebuildVehicle(String vehicleName) {
		
	}
}
