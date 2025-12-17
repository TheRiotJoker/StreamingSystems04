// Java
package com.streamingsys.events.vehicle;

import com.streamingsys.events.Event;
import lombok.NoArgsConstructor;

import static com.streamingsys.events.EventType.VEHICLE_REMOVED_EVENT;

@NoArgsConstructor
public final class VehicleRemovedEvent extends Event {

	public VehicleRemovedEvent(String name) {
		super(name);
		this.eventType = VEHICLE_REMOVED_EVENT;
	}
}
