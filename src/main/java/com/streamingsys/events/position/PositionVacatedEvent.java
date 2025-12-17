package com.streamingsys.events.position;

import com.streamingsys.events.Event;
import com.streamingsys.model.Position;
import lombok.Getter;
import lombok.NoArgsConstructor;

import static com.streamingsys.events.EventType.POSITION_VACATED_EVENT;

@Getter
@NoArgsConstructor
public class PositionVacatedEvent extends Event {
	private Position p;
	
	public PositionVacatedEvent(Position p) {
		super(p.toString());
		this.p = p;
		this.eventType = POSITION_VACATED_EVENT;
	}
	
}
