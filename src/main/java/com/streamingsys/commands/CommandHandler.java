package com.streamingsys.commands;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamingsys.events.EventType;
import com.streamingsys.events.VehicleCreatedEvent;
import com.streamingsys.events.VehicleMovedEvent;
import com.streamingsys.events.VehicleRemovedEvent;
import com.streamingsys.exception.VehicleDoesNotExistException;
import com.streamingsys.exception.VehicleNameAlreadyExistsException;
import lombok.Getter;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.IOException;
import java.util.HashSet;
import java.util.Objects;
import java.util.Properties;

import static com.streamingsys.events.EventType.*;
import static java.nio.charset.StandardCharsets.UTF_8;

public class CommandHandler {

	public static final Properties producerProps = new Properties();
	public static final String TOPIC_NAME = "lidar-event-store";
	
	private final ObjectMapper objectMapper;

	private HashSet<String> takenNames;
	
	public CommandHandler() {
		takenNames = new HashSet<>();
		objectMapper = new ObjectMapper();

		String bootstrap = System.getProperty("bootstrap.servers", "localhost:9092");
		
		producerProps.put("bootstrap.servers", bootstrap);
		producerProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		producerProps.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
	}
	
	@Getter
	private static final CommandHandler commandHandler = new CommandHandler();
	
	public void handle(CreateVehicleCommand command) throws IOException {
		String vehicleName = command.name();
		
		if(Objects.isNull(command.name()) || command.name().isBlank()) throw new IllegalArgumentException("Name invalid.");
		
		if(Objects.isNull(command.position())) throw new IllegalArgumentException("Position is null");
		
		if(takenNames.contains(vehicleName)) throw new VehicleNameAlreadyExistsException();
		
		takenNames.add(vehicleName);

		VehicleCreatedEvent event = VehicleCreatedEvent.createFromCommand(command);
		
		storeEvent(event.name(), objectMapper.writeValueAsString(event), VEHICLE_CREATED_EVENT);
	}
	
	public void handle(RemoveVehicleCommand command) throws IOException {
		validateVehicleExistence(command.name());
		
		takenNames.remove(command.name());

		VehicleRemovedEvent event = VehicleRemovedEvent.createFromCommand(command);

		storeEvent(event.name(), objectMapper.writeValueAsString(event), VEHICLE_REMOVED_EVENT);
	}
	
	
	public void handle(MoveVehicleCommand command) throws IOException {
		validateVehicleExistence(command.name());

		if(Objects.isNull(command.position()) || command.position().isZero()) throw new IllegalArgumentException("Invalid movement vector!");
		
		VehicleMovedEvent event = VehicleMovedEvent.createFromCommand(command);

		storeEvent(event.name(), objectMapper.writeValueAsString(event), VEHICLE_MOVED_EVENT);
	}
	
	private void storeEvent(String key, String payload, EventType eventType) {
		try(Producer<String, String> producer = new KafkaProducer<>(producerProps)) {
			ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC_NAME, key, payload);
			record.headers().add("eventType", eventType.name().getBytes(UTF_8));
			producer.send(record);
		}
	}
	
	private void validateVehicleExistence(String name) {
		if(!takenNames.contains(name)) throw new VehicleDoesNotExistException("Vehicle does not exist!");
	}
}
