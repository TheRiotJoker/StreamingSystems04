package com.streamingsys.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamingsys.model.domain.Vehicle;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.*;

import static com.streamingsys.events.EventType.*;
import static com.streamingsys.util.Utilities.getHeader;

public class EventReader {
	private final String topic;
	private final Properties consumerProps;
	private final ObjectMapper mapper = new ObjectMapper();
	
	public EventReader(String bootstrapServers, String topic) {
		this.topic = topic;
		
		this.consumerProps = new Properties();
		
		consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "on-demand-readers");
		consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
		consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
		consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
	}
	
	public Set<String> getTakenVehicleNames() {
		HashSet<String> vehicleNames = new HashSet<>();
		
		try(KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
			consumer.subscribe(List.of(topic));

			while(true) {
				ConsumerRecords<String,String> records = consumer.poll(Duration.ofSeconds(1));
				
				if(records.isEmpty()) {
					break;
				}
				
				for(ConsumerRecord<String, String> consumerRecord : records) {
					
					String eventType = getHeader(consumerRecord, "eventType");
					
					if(VEHICLE_CREATED_EVENT.toString().equals(eventType)) {
						vehicleNames.add(consumerRecord.key());
					}

					if(VEHICLE_REMOVED_EVENT.toString().equals(eventType)) {
						vehicleNames.remove(consumerRecord.key());
					}
					
				}
			}
		}
		return vehicleNames;
	}

	public Optional<Vehicle> getVehicle(String vehicleName) {
		Optional<Vehicle> vehicleOptional = Optional.empty();

		try(KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
			consumer.subscribe(List.of(topic));

			while(true) {
				ConsumerRecords<String,String> records = consumer.poll(Duration.ofSeconds(1));

				if(records.isEmpty()) {
					break;
				}

				for(ConsumerRecord<String, String> consumerRecord : records) {
					
					if(!consumerRecord.key().equals(vehicleName)) break;
					
					String eventType = getHeader(consumerRecord, "eventType");

					if(VEHICLE_CREATED_EVENT.toString().equals(eventType)) {
						VehicleCreatedEvent event = mapper.readValue(consumerRecord.value(), VehicleCreatedEvent.class);

						vehicleOptional = Optional.of(new Vehicle(event.name(), event.position()));
					}
					
					if(VEHICLE_MOVED_EVENT.toString().equals(eventType) && vehicleOptional.isPresent()) {
						VehicleMovedEvent event = mapper.readValue(consumerRecord.value(), VehicleMovedEvent.class);
						
						vehicleOptional.get().applyMove(event.position());
					}
					
					if(VEHICLE_REMOVED_EVENT.toString().equals(eventType)) {
						vehicleOptional = Optional.empty();
					}
				}
			}
		} catch (JsonProcessingException e) {
			throw new RuntimeException(e);
		}
		return vehicleOptional;
	}
	
}
