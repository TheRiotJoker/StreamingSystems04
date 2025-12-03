package com.streamingsys.events;

import com.streamingsys.model.Position;
import com.streamingsys.commands.CreateVehicleCommand;

public record VehicleCreatedEvent(String name, Position position) {
	public static VehicleCreatedEvent createFromCommand(CreateVehicleCommand command) {
		return new VehicleCreatedEvent(command.name(), command.position());
	}

} 
