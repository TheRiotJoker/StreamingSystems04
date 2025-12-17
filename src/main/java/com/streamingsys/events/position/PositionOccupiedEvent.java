package com.streamingsys.events.position;

import com.streamingsys.events.Event;
import com.streamingsys.model.Position;
import lombok.Getter;
import lombok.NoArgsConstructor;

import static com.streamingsys.events.EventType.POSITION_OCCUPIED_EVENT;

@NoArgsConstructor
@Getter
public class PositionOccupiedEvent extends Event {
	private Position position;
	private String occupiedBy;
	
	public PositionOccupiedEvent(Position p, String occupiedBy) {
		super(p.toString());
		this.position = p;
		this.occupiedBy = occupiedBy;
		this.eventType = POSITION_OCCUPIED_EVENT;
	}
	
}
