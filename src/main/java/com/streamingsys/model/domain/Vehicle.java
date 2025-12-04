package com.streamingsys.model.domain;

import com.streamingsys.exception.IllegalMovementException;
import com.streamingsys.model.Position;
import lombok.Getter;

@Getter
public class Vehicle {
	private final String name;
	private Position position;
	private int numberOfMoves;

	public Vehicle(String name, Position position) {
		this.name = name;
		this.position = position;
		this.numberOfMoves = 0;
	}

	public void applyMove(Position movement) {
		if(movement.isZero()) throw new IllegalMovementException("Zero is not a valid movement vector!");
		this.position.add(movement);
		this.numberOfMoves++;
	}
}
