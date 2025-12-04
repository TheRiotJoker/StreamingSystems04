package com.streamingsys.model.domain;

import com.streamingsys.exception.IllegalMovementException;
import com.streamingsys.model.Position;
import lombok.Getter;

import java.util.Objects;

@Getter
public class Vehicle {
	private final String name;
	private Position position;
	private int numberOfMoves;

	public Vehicle(String name, Position position) {

		if(Objects.isNull(position)) throw new IllegalArgumentException("Position is null");

		if(Objects.isNull(name) || name.isBlank()) throw new IllegalArgumentException("Name invalid.");

		this.name = name;
		this.position = position;
		this.numberOfMoves = 0;
	}

	public void applyMove(Position movement) {
		if(Objects.isNull(movement) || movement.isZero()) throw new IllegalMovementException("Invalid movement vector!");
		
		this.position.add(movement);
		this.numberOfMoves++;
	}
}
