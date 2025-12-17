package com.streamingsys.model.domain;

import com.streamingsys.events.Event;
import com.streamingsys.events.position.PositionOccupiedEvent;
import com.streamingsys.events.position.PositionVacatedEvent;
import com.streamingsys.model.Position;
import lombok.Getter;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

@Getter
public class PositionAggregate {
	private Position position;
	private String occupiedBy;
	
	private List<Event> pendingEvents = new ArrayList<>();
	
	private PositionAggregate() {}
	
	public static PositionAggregate create(Position p, String occupiedBy) {
		PositionAggregate positionAggregate = new PositionAggregate();
		
		positionAggregate.process(new PositionOccupiedEvent(p, occupiedBy));
		
		return positionAggregate;
	}
	
	public void vacate() {
		if(Objects.isNull(this.occupiedBy)) {
			throw new IllegalStateException("There is nothing occupying this position!");
		}
		
		this.process(new PositionVacatedEvent(position));
	}
	
	public void occupy(String occupiedBy) {
		if(Objects.nonNull(this.occupiedBy)) {
			throw new IllegalStateException("This position is already occupied!");
		}

		process(new PositionOccupiedEvent(this.position, occupiedBy));
	}
	
	public static PositionAggregate rehydrateFrom(List<Event> events) {
		PositionAggregate positionAggregate = new PositionAggregate();
		
		events.forEach(positionAggregate::when);
		
		return positionAggregate;
	}
	
	private void process(Event e) {
		when(e);
		pendingEvents.add(e);
	}
	
	private void when(Event e) {
		switch(e) {
			case PositionOccupiedEvent event -> {
				this.occupiedBy = event.getOccupiedBy();
				this.position = event.getPosition();
			}
			case PositionVacatedEvent event -> {
				this.occupiedBy = null;
			}
			default -> throw new IllegalStateException("Unexpected value: " + e.getEventType());
		}
		
	}
	
	public Optional<String> getOccupiedBy() {
		return Objects.isNull(occupiedBy) ? Optional.empty() : Optional.of(occupiedBy);
	}
	
}
