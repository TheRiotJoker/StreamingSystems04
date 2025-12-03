package com.streamingsys.commands;

import com.streamingsys.model.Position;

public interface VehicleCommands {
	void createVehicle(String name, Position startPosition) throws Exception;
	void moveVehicle(String name, Position moveVector) throws Exception;
	void removeVehicle(String name) throws Exception;
}
