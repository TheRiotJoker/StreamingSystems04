package com.streamingsys.exception;

public class VehicleDoesNotExistException extends RuntimeException {
	public VehicleDoesNotExistException(String message) {
		super(message);
	}
}
