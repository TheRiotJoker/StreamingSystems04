package com.streamingsys.events;

import com.streamingsys.model.Position;
import com.streamingsys.commands.MoveVehicleCommand;

public record VehicleMovedEvent(String name, Position position) {
	public static VehicleMovedEvent createFromCommand(MoveVehicleCommand command) {
		return new VehicleMovedEvent(command.name(), command.position());
	}
}
