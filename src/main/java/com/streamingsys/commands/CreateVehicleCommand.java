package com.streamingsys.commands;

import com.streamingsys.model.Position;

public record CreateVehicleCommand(String name, Position position) {}
