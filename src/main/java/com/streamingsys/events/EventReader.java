package com.streamingsys.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamingsys.events.position.PositionOccupiedEvent;
import com.streamingsys.events.position.PositionVacatedEvent;
import com.streamingsys.events.vehicle.VehicleCreatedEvent;
import com.streamingsys.events.vehicle.VehicleMovedEvent;
import com.streamingsys.events.vehicle.VehicleRemovedEvent;
import com.streamingsys.model.Position;
import com.streamingsys.model.domain.PositionAggregate;
import com.streamingsys.model.domain.Vehicle;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.*;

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

	public Optional<Vehicle> getVehicle(String vehicleName) {
		List<Event> events = new ArrayList<>();

		try(KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
			consumer.subscribe(List.of(topic));

			while(true) {
				ConsumerRecords<String,String> records = consumer.poll(Duration.ofSeconds(1));

				if(records.isEmpty()) {
					break;
				}

				for(ConsumerRecord<String, String> consumerRecord : records) {

					String eventType = getHeader(consumerRecord, "eventType");
					
					if(!consumerRecord.key().equals(vehicleName) || Objects.isNull(eventType)) continue;
					
					String json = consumerRecord.value();

					Event event = switch (eventType) {
						case "VEHICLE_CREATED_EVENT" -> mapper.readValue(json, VehicleCreatedEvent.class);
						case "VEHICLE_MOVED_EVENT" -> mapper.readValue(json, VehicleMovedEvent.class);
						case "VEHICLE_REMOVED_EVENT" -> mapper.readValue(json, VehicleRemovedEvent.class);
						default -> throw new IllegalStateException("Unknown event type: " + eventType);
					};
					
					events.add(event);
				}
			}
		} catch (JsonProcessingException e) {
			throw new RuntimeException(e);
		}
		return events.isEmpty() ? Optional.empty() : Optional.of(Vehicle.rehydrateFrom(events));
	}
	
	public Optional<PositionAggregate> getPositionAggregate(Position p) {
		List<Event> events = new ArrayList<>();
		
		String positionKey = p.toString();

		try(KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
			consumer.subscribe(List.of(topic));

			while(true) {
				ConsumerRecords<String,String> records = consumer.poll(Duration.ofSeconds(1));

				if(records.isEmpty()) {
					break;
				}

				for(ConsumerRecord<String, String> consumerRecord : records) {

					String eventType = getHeader(consumerRecord, "eventType");

					if(!consumerRecord.key().equals(positionKey) || Objects.isNull(eventType)) continue;

					String json = consumerRecord.value();

					Event event = switch (eventType) {
						case "POSITION_VACATED_EVENT" -> mapper.readValue(json, PositionVacatedEvent.class);
						case "POSITION_OCCUPIED_EVENT" -> mapper.readValue(json, PositionOccupiedEvent.class);
						default -> throw new IllegalStateException("Unknown event type: " + eventType);
					};

					events.add(event);
				}
			}
		} catch (JsonProcessingException e) {
			throw new RuntimeException(e);
		}
		return events.isEmpty() ? Optional.empty() : Optional.of(PositionAggregate.rehydrateFrom(events));
	}
}
