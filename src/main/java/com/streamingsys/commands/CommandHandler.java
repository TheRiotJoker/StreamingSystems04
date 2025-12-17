package com.streamingsys.commands;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamingsys.events.Event;
import com.streamingsys.events.EventReader;
import com.streamingsys.exception.VehicleDoesNotExistException;
import com.streamingsys.exception.VehicleNameAlreadyExistsException;
import com.streamingsys.model.Position;
import com.streamingsys.model.domain.PositionAggregate;
import com.streamingsys.model.domain.Vehicle;
import lombok.Getter;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.List;
import java.util.Optional;
import java.util.Properties;

import static java.nio.charset.StandardCharsets.UTF_8;

public class CommandHandler {

	public static final Properties producerProps = new Properties();
	public static final String TOPIC_NAME = "vehicle-event-store";
	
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
	
	public void handle(CreateVehicleCommand command) {
		String vehicleName = command.name();
		
		Optional<Vehicle> vehicleOptional = eventReader.getVehicle(vehicleName);
	
		if(vehicleOptional.isPresent() && !vehicleOptional.get().isRemoved()) throw new VehicleNameAlreadyExistsException();

		Vehicle vehicle = Vehicle.create(vehicleName, command.position());
		
		occupyPosition(command.position(), vehicle);
		
		storeEvents(vehicle.getPendingEvents());
	}
	
	public void handle(RemoveVehicleCommand command) {
		Vehicle vehicle = getVehicle(command.name());
		PositionAggregate positionAggregate = getPositionAggregate(vehicle.getPosition());

		vehicle.remove();
		positionAggregate.vacate();
		
		storeEvents(vehicle.getPendingEvents());
		storeEvents(positionAggregate.getPendingEvents());
	}
	
	
	public void handle(MoveVehicleCommand command) {
		Vehicle vehicle = getVehicle(command.name());
		
		PositionAggregate currentPosition = getPositionAggregate(vehicle.getPosition());

		vehicle.move(command.position());
		
		if(!vehicle.isRemoved()) {
			occupyPosition(vehicle.getPosition(), vehicle);
		}
		
		currentPosition.vacate();
		
		storeEvents(vehicle.getPendingEvents());
		storeEvents(currentPosition.getPendingEvents());
		
	}
	
	private void occupyPosition(Position p, Vehicle v) {
		Optional<PositionAggregate> aggregate = eventReader.getPositionAggregate(p);
		
		aggregate.flatMap(PositionAggregate::getOccupiedBy)
				.ifPresent(name -> handle(new RemoveVehicleCommand(name)));
		
		aggregate = eventReader.getPositionAggregate(p);
		
		PositionAggregate p1 = aggregate.map(agg -> {
			agg.occupy(v.getName()); 
			return agg;
		}).orElseGet(() -> PositionAggregate.create(p, v.getName()));
		
		storeEvents(p1.getPendingEvents());
	}
	
	private void storeEvents(List<Event> events) {
		try(Producer<String, String> producer = new KafkaProducer<>(producerProps)) {
			for(Event event : events) {
				ProducerRecord<String, String> producerRecord;
				try {
					producerRecord = new ProducerRecord<>(TOPIC_NAME, event.getAggregateId(), objectMapper.writeValueAsString(event));
				} catch (JsonProcessingException e) {
					throw new RuntimeException(e);
				}
				producerRecord.headers().add("eventType", event.getEventType().name().getBytes(UTF_8));
				producer.send(producerRecord);
			}
			producer.flush();
		}
	}
	
	private Vehicle getVehicle(String name) {
		Optional<Vehicle> vehicleOptional = eventReader.getVehicle(name);

		if(vehicleOptional.isEmpty()) {
			throw new VehicleDoesNotExistException("Vehicle does not exist!");
		}
		
		return vehicleOptional.get();
	}
	
	private PositionAggregate getPositionAggregate(Position p) {
		Optional<PositionAggregate> positionAggregateOptional = eventReader.getPositionAggregate(p);

		if(positionAggregateOptional.isEmpty()) {
			throw new IllegalStateException("This should never happen.");
		}
		
		return positionAggregateOptional.get();
	}
	
}
