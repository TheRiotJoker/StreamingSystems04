package com.streamingsys.queries;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamingsys.commands.CommandHandler;
import com.streamingsys.events.EventType;
import com.streamingsys.events.VehicleCreatedEvent;
import com.streamingsys.events.VehicleMovedEvent;
import com.streamingsys.events.VehicleRemovedEvent;
import com.streamingsys.model.query.VehicleView;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.io.IOException;
import java.util.Objects;
import java.util.Properties;

import static com.streamingsys.util.Utilities.getHeader;
import static java.time.Duration.ofSeconds;
import static java.util.Collections.singletonList;

public class QueryProjectionHandler {
	private final ObjectMapper objectMapper = new ObjectMapper();
	private final ReadRepository repository;
	private boolean readFromQueue = true;
	
	private static final Properties consumerProps = new Properties();

	
	public QueryProjectionHandler() {

		String bootstrap = System.getProperty("bootstrap.servers", "localhost:9092");
		String groupId = System.getProperty("test.group.id", "default-group");

		
		consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
		consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
		consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
		consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
		consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		
		repository = ReadRepository.getReadRepository();
	}
	
	public void startConsuming() {
		try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
			consumer.subscribe(singletonList(CommandHandler.TOPIC_NAME));
			while (readFromQueue) {
				ConsumerRecords<String, String> records = consumer.poll(ofSeconds(1));
				for (ConsumerRecord<String, String> streamRecord : records) {
					try {
						handleRecord(streamRecord);
					} catch(Exception e) {
						e.printStackTrace();
					}
				}
				consumer.commitSync();
			}
		}
	}
	
	public void stopConsuming() {
		readFromQueue = false;
	}
	
	private void handleRecord(ConsumerRecord<String, String> record) throws IOException {
		String payload = record.value();
		String typeAsString = getHeader(record, "eventType");
		
		if(Objects.isNull(typeAsString)) return;
		
		EventType type = EventType.valueOf(typeAsString);
		
		switch(type) {
			case VEHICLE_MOVED_EVENT -> {
				VehicleMovedEvent event = objectMapper.readValue(payload, VehicleMovedEvent.class);
				VehicleView view = repository.getVehicle(event.getAggregateId());
				
				if(Objects.isNull(view)) {
					System.err.println("Found an invalid event");
					throw new RuntimeException();
				}
				view.applyMove(event.getPosition());
			}
			case VEHICLE_CREATED_EVENT -> {
				VehicleCreatedEvent event = objectMapper.readValue(payload, VehicleCreatedEvent.class);
				
				repository.addVehicle(new VehicleView(event.getAggregateId(), event.getPosition()));
			}
			case VEHICLE_REMOVED_EVENT -> {
				VehicleRemovedEvent event = objectMapper.readValue(payload, VehicleRemovedEvent.class);
				
				repository.removeVehicle(event.getAggregateId());
			}
			case null, default -> throw new IllegalArgumentException("Unknown event type!");
		}
	}
}
