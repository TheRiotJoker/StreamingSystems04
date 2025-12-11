// java
package com.streamingsys.model.query;

import com.streamingsys.model.Position;

public class VehicleView implements VehicleDTO {
	private final String name;
	private Position position;
	private int numberOfMoves;

	public VehicleView(String name, Position position) {
		this.name = name;
		this.position = position;
		this.numberOfMoves = 0;
	}

	public void applyMove(Position movement) {
		this.position = this.position.add(movement);
		this.numberOfMoves++;
	}

	@Override
	public String getName() {
		return name;
	}

	@Override
	public Position getPosition() {
		return position;
	}

	@Override
	public int getNumberOfMoves() {
		return numberOfMoves;
	}
}
