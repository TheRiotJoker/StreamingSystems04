package com.streamingsys.events;

import com.streamingsys.commands.RemoveVehicleCommand;

public record VehicleRemovedEvent(String name) {
	public static VehicleRemovedEvent createFromCommand(RemoveVehicleCommand command) {
		return new VehicleRemovedEvent(command.name());
	}
}
