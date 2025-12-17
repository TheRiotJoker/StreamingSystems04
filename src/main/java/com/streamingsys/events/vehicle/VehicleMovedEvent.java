package com.streamingsys.events.vehicle;

import com.streamingsys.events.Event;
import com.streamingsys.model.Position;
import lombok.NoArgsConstructor;

import static com.streamingsys.events.EventType.VEHICLE_MOVED_EVENT;

@NoArgsConstructor
public class VehicleMovedEvent extends Event {
	private Position position;

	public VehicleMovedEvent(String vehicleName, Position position) {
		super(vehicleName);
		this.position = position;
		this.eventType = VEHICLE_MOVED_EVENT;
	}

	public Position getPosition() {
		return position;
	}
}
