package com.streamingsys.events;

import lombok.Getter;
import lombok.NoArgsConstructor;

import static com.streamingsys.events.EventType.*;


@NoArgsConstructor
public class Event {

	protected String aggregateId;
	
	@Getter
	protected EventType eventType;
	
	public Event(String aggregateId) {
		this.aggregateId = aggregateId;
		this.eventType = UNKNOWN;
	}
	
	public String getAggregateId() {
		return aggregateId;
	}
}
