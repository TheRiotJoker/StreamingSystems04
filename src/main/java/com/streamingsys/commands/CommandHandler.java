package com.streamingsys.commands;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamingsys.events.*;
import com.streamingsys.exception.VehicleDoesNotExistException;
import com.streamingsys.exception.VehicleNameAlreadyExistsException;
import com.streamingsys.model.domain.Vehicle;
import lombok.Getter;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.IOException;
import java.util.Optional;
import java.util.Properties;

import static com.streamingsys.events.EventType.*;
import static java.nio.charset.StandardCharsets.UTF_8;

public class CommandHandler {

	public static final Properties producerProps = new Properties();
	public static final String TOPIC_NAME = "lidar-event-store-version-2";
	
	private final ObjectMapper objectMapper;
	
	private final EventReader eventReader;
	
	public CommandHandler() {
		objectMapper = new ObjectMapper();

		String bootstrap = System.getProperty("bootstrap.servers", "localhost:9092");

		eventReader = new EventReader(bootstrap, TOPIC_NAME);
		
		producerProps.put("bootstrap.servers", bootstrap);
		producerProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
		producerProps.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
	}
	
	@Getter
	private static final CommandHandler commandHandler = new CommandHandler();
	
	public void handle(CreateVehicleCommand command) throws IOException {
		String vehicleName = command.name();
		
		if(eventReader.getTakenVehicleNames().contains(vehicleName)) throw new VehicleNameAlreadyExistsException();

		Vehicle vehicle = new Vehicle(command.name(), command.position());
		
		VehicleCreatedEvent event = VehicleCreatedEvent.createFromCommand(command);
		
		storeEvent(event.name(), objectMapper.writeValueAsString(event), VEHICLE_CREATED_EVENT);
	}
	
	public void handle(RemoveVehicleCommand command) throws IOException {
		validateVehicleExistence(command.name());

		VehicleRemovedEvent event = VehicleRemovedEvent.createFromCommand(command);

		storeEvent(event.name(), objectMapper.writeValueAsString(event), VEHICLE_REMOVED_EVENT);
	}
	
	
	public void handle(MoveVehicleCommand command) throws IOException {
		Optional<Vehicle> vehicleOptional = eventReader.getVehicle(command.name());
		
		if(vehicleOptional.isEmpty()) throw new VehicleDoesNotExistException("Vehicle does not exist!");
		
		Vehicle vehicle = vehicleOptional.get();
		
		vehicle.applyMove(command.position());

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
		if(!eventReader.getTakenVehicleNames().contains(name)) throw new VehicleDoesNotExistException("Vehicle does not exist!");
	}
}
