package com.streamingsys.queries;

import com.streamingsys.model.Position;
import com.streamingsys.model.query.VehicleView;
import com.streamingsys.model.query.VehicleDTO;

import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.stream.Collectors;

public class QueryImpl implements Query {
	
	private ReadRepository repository;
	private QueryProjectionHandler projectionHandler;
	
	public QueryImpl() {
		repository = ReadRepository.getReadRepository();
		projectionHandler = new QueryProjectionHandler();
		
		Thread t = new Thread(() -> projectionHandler.startConsuming());
		t.setDaemon(true);
		t.start();

	}
	@Override
	public VehicleDTO getVehicleByName(String name) {
		return repository.getVehicle(name);
	}

	@Override
	public Enumeration<VehicleDTO> getVehicles() {
		return Collections.enumeration(mapToDTO(repository.getAllVehicles()));
	}

	@Override
	public Enumeration<VehicleDTO> getVehiclesAtPosition(Position position) {
		return Collections.enumeration(mapToDTO(repository.getAllVehiclesAtPosition(position))); 
	}
	
	private Collection<VehicleDTO> mapToDTO(Collection<VehicleView> vehicleViews) {
		return vehicleViews.stream().map(v -> (VehicleDTO) v).collect(Collectors.toList());
	}
}
