package com.streamingsys.commands;

import com.streamingsys.model.Position;

public record MoveVehicleCommand(String name, Position position) {}
