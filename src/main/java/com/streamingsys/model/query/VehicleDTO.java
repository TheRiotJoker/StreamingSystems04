package com.streamingsys.model.query;

import com.streamingsys.model.Position;

public interface VehicleDTO {
	String getName();
	Position getPosition();
	int getNumberOfMoves();
}
