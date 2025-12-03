package com.streamingsys.queries;

import com.streamingsys.model.Position;
import com.streamingsys.model.query.VehicleView;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static lombok.AccessLevel.PRIVATE;

@NoArgsConstructor(access = PRIVATE)
public class ReadRepository {
	private final Map<String, VehicleView> vehicles = new ConcurrentHashMap<>();
	
	@Getter
	private static final ReadRepository readRepository  = new ReadRepository();
	
	
	public void addVehicle(VehicleView vehicleView) {
		System.out.println("I saved a vehicle:"+vehicleView.getName());
		vehicles.put(vehicleView.getName(), vehicleView);
	}
	
	public void removeVehicle(String name) {
		vehicles.remove(name);
	}
	
	public VehicleView getVehicle(String name) {
		return vehicles.get(name);
	}
	
	public Collection<VehicleView> getAllVehicles() {
		return vehicles.values();
	}
	
	public Collection<VehicleView> getAllVehiclesAtPosition(Position p) {
		Collection<VehicleView> allVehicles = vehicles.values();
		
		return allVehicles.stream().filter( v -> v.getPosition().compareTo(p) == 0).toList();
	}
}
