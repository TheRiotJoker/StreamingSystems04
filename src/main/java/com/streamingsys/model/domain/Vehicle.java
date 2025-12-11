package com.streamingsys.model.domain;

import com.streamingsys.events.Event;
import com.streamingsys.events.VehicleCreatedEvent;
import com.streamingsys.events.VehicleMovedEvent;
import com.streamingsys.events.VehicleRemovedEvent;
import com.streamingsys.exception.IllegalMovementException;
import com.streamingsys.exception.VehicleDoesNotExistException;
import com.streamingsys.model.Position;
import lombok.Getter;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

@Getter
public class Vehicle {
	private String name;
	private Position position;
	private int numberOfMoves;
	private boolean removed;
	
	private final List<Event> pendingEvents = new ArrayList<>();

	private Vehicle() {
	}
	
	public static Vehicle create(String name, Position position) {
		if(Objects.isNull(position)) throw new IllegalArgumentException("Position is null");

		if(Objects.isNull(name) || name.isBlank()) throw new IllegalArgumentException("Name invalid.");
		
		Vehicle vehicle = new Vehicle();

		vehicle.process(new VehicleCreatedEvent(name, position));
		
		return vehicle;
	}
	
	public void remove() {
		if(this.removed) {
			throw new VehicleDoesNotExistException("Vehicle does not exist!");
		}
		this.process(new VehicleRemovedEvent(this.name));
	}

	public void move(Position movement) {
		if(Objects.isNull(movement) || movement.isZero()) throw new IllegalMovementException("Invalid movement vector!");

		if(this.removed) {
			throw new VehicleDoesNotExistException("Vehicle already removed!");
		}
		
		this.process(new VehicleMovedEvent(this.name, movement));
	}
	
	public static Vehicle rehydrateFrom(List<Event> events) {
		Vehicle vehicle = new Vehicle();
		
		events.forEach(vehicle::when);
		
		return vehicle;
	}
	
	public void process(Event event) {
		when(event);
		pendingEvents.add(event);
	}
	
	public void when(Event toApply) {
		switch(toApply) {
			case VehicleCreatedEvent event -> {
				this.name = event.getAggregateId();
				this.position = event.getPosition();
				this.numberOfMoves = 0;
				this.removed = false;
			}
			case VehicleRemovedEvent event -> {
				this.removed = true;
			}
			case VehicleMovedEvent event -> {
				this.position.add(event.getPosition());
				this.numberOfMoves++;
			}
			default -> throw new IllegalStateException("Unexpected value: " + toApply);
		}
	}
}
