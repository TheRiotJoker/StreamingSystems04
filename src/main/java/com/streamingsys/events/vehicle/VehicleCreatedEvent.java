// Java
package com.streamingsys.events.vehicle;

import com.streamingsys.events.Event;
import com.streamingsys.model.Position;
import lombok.Getter;
import lombok.NoArgsConstructor;

import static com.streamingsys.events.EventType.VEHICLE_CREATED_EVENT;


@NoArgsConstructor
@Getter
public final class VehicleCreatedEvent extends Event {
	private Position position;

	public VehicleCreatedEvent(String name, Position position) {
		super(name);
		this.position = position;
		this.eventType = VEHICLE_CREATED_EVENT;
	}
}
