package com.streamingsys.commands;

import com.streamingsys.model.Position;

import java.util.Objects;

public class VehicleCommandsImpl implements VehicleCommands {
	@Override
	public void createVehicle(String name, Position startPosition) throws Exception {
		CommandHandler.getCommandHandler().handle(new CreateVehicleCommand(name, startPosition));
	}

	@Override
	public void moveVehicle(String name, Position moveVector) throws Exception {
		if(Objects.isNull(moveVector) || moveVector.isZero()) throw new IllegalArgumentException("Invalid movement vector!");
		CommandHandler.getCommandHandler().handle(new MoveVehicleCommand(name, moveVector));
	}

	@Override
	public void removeVehicle(String name) throws Exception {
		CommandHandler.getCommandHandler().handle(new RemoveVehicleCommand(name));

	}
}
