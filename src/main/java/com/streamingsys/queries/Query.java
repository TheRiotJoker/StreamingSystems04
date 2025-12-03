package com.streamingsys.queries;

import com.streamingsys.model.Position;
import com.streamingsys.model.query.VehicleDTO;

import java.util.Enumeration;

public interface Query {
	VehicleDTO getVehicleByName(String name);
	Enumeration<VehicleDTO> getVehicles();
	Enumeration<VehicleDTO> getVehiclesAtPosition(Position position);
}
