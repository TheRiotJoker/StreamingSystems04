package com.streamingsys;

import com.streamingsys.commands.CommandHandler;
import com.streamingsys.commands.VehicleCommands;
import com.streamingsys.commands.VehicleCommandsImpl;
import com.streamingsys.exception.IllegalMovementException;
import com.streamingsys.exception.VehicleDoesNotExistException;
import com.streamingsys.exception.VehicleNameAlreadyExistsException;
import com.streamingsys.model.Position;
import com.streamingsys.model.query.VehicleDTO;
import com.streamingsys.queries.Query;
import com.streamingsys.queries.QueryImpl;
import com.streamingsys.queries.ReadRepository;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.*;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class VehicleTest {

	static KafkaContainer kafka;
	static AdminClient admin;
	
	@BeforeAll
	static void startKafka() {
		kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.0"));
		kafka.start();
		System.setProperty("bootstrap.servers", kafka.getBootstrapServers());


		// create topics needed by the app
		admin = AdminClient.create(adminProps());
	}
	
	@AfterAll
	static void stopKafka() {
		if (kafka != null) kafka.stop();
		System.clearProperty("bootstrap.servers");
	}
	
	@BeforeEach
	void setUp() {
		ReadRepository.getReadRepository().deleteAll();
		System.setProperty("group.id", UUID.randomUUID().toString());
		try {
			admin.deleteTopics(List.of(CommandHandler.TOPIC_NAME)).all().get();
		} catch (Exception ignored) { /* topic may not exist */ }
		try {
			admin.createTopics(List.of(new NewTopic(CommandHandler.TOPIC_NAME, 1, (short) 1))).all().get();
		} catch (Exception ignored) { /* topic may already exist */ }
	}
	
	static Stream<Arguments> illegalCreationArguments() {
		return Stream.of(
				Arguments.of("", new Position(0,0)),
				Arguments.of(null, new Position(0,0)),
				Arguments.of("Valid name", null)
		);
	}
	
	private static Properties adminProps() {
		Properties p = new Properties();
		p.put("bootstrap.servers", System.getProperty("bootstrap.servers"));
		return p;
	}
	
	@Test
	void testVehicleMovement() throws Exception {
		String vehicleName = "Beepington Boopington";
		Position p = new Position(0,0);

		// prepare
		Query query = new QueryImpl();
		VehicleCommands commands = new VehicleCommandsImpl();
		

		// execute

		commands.createVehicle(vehicleName, p);
		commands.moveVehicle(vehicleName, new Position(5,5));
		commands.moveVehicle(vehicleName, new Position(2,3));

		// assert
		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNotNull();
			assertThat(dto.getName()).isEqualTo(vehicleName);
			assertThat(dto.getPosition()).isEqualByComparingTo(new Position(7,8));
		});
	}


	@Test
	void testCreateRemoveRecreateVehicle() throws Exception {
		String vehicleName = "My Vehicle";
		Position p = new Position(0,0);

		// prepare
		Query query = new QueryImpl();
		VehicleCommands commands = new VehicleCommandsImpl();

		commands.createVehicle(vehicleName, p);
		commands.moveVehicle(vehicleName, new Position(2,2));
		commands.removeVehicle(vehicleName);

		commands.createVehicle(vehicleName, p);
		commands.moveVehicle(vehicleName, new Position(4,4));
		
		// assert
		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNotNull();
			assertThat(dto.getName()).isEqualTo(vehicleName);
			assertThat(dto.getPosition()).isEqualByComparingTo(new Position(4,4));
		});
	}
	
	@Test
	void testGetVehiclesAtPosition() throws Exception {
		Position p = new Position(4,5);
		// prepare
		Query query = new QueryImpl();
		VehicleCommands commands = new VehicleCommandsImpl();

		commands.createVehicle("Vehicle 1", p);
		commands.createVehicle("Vehicle 2", p);
		commands.createVehicle("Vehicle 3", p);
		commands.createVehicle("Vehicle 4", new Position(1,1));
		commands.createVehicle("Vehicle 5", new Position(2,3));
		

		// assert
		await().atMost(10, SECONDS).untilAsserted(() -> {
			ArrayList<VehicleDTO> dtos = Collections.list(query.getVehiclesAtPosition(p));
			
			assertThat(dtos).hasSize(3);
		});
	}

	@Test
	void testGetAllVehicles() throws Exception {
		
		// prepare
		Query query = new QueryImpl();
		VehicleCommands commands = new VehicleCommandsImpl();
		
		commands.createVehicle("HONK", new Position(1,1));
		commands.createVehicle("HONK HONK", new Position(2,3));


		// assert
		await().atMost(10, SECONDS).untilAsserted(() -> {
			ArrayList<VehicleDTO> dtos = Collections.list(query.getVehicles());

			assertThat(dtos).hasSize(2);
		});
	}



	@Test
	void testVehicleDeletion() throws Exception {
		String vehicleName = "Beepington Boopington II";
		Position p = new Position(0,0);

		// prepare
		Query query = new QueryImpl();
		VehicleCommands commands = new VehicleCommandsImpl();
		// execute

		commands.createVehicle(vehicleName, p);

		// assert
		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNotNull();
			assertThat(dto.getName()).isEqualTo(vehicleName);
			assertThat(dto.getPosition()).isEqualByComparingTo(p);
		});
		
		commands.removeVehicle(vehicleName);

		// assert
		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNull();
		});
	}


	@ParameterizedTest()
	@MethodSource("illegalCreationArguments")
	void testVehicleCreationBlankName(String vehicleName, Position p) {
		// prepare
		VehicleCommands commands = new VehicleCommandsImpl();
		
		// assert
		assertThatThrownBy(() -> commands.createVehicle(vehicleName, p)).isInstanceOf(IllegalArgumentException.class);
	}

	
	@Test
	void testVehicleNameAlreadyExists() throws Exception {
		String vehicleName = "Vehicle that will already have existed";
		Position p = new Position(0,0);
		// prepare
		VehicleCommands commands = new VehicleCommandsImpl();
		
		commands.createVehicle(vehicleName, p);

		// assert
		assertThatThrownBy(() -> commands.createVehicle(vehicleName, p)).isInstanceOf(VehicleNameAlreadyExistsException.class);
	}
	
	@Test
	void testMovementWithIllegalVectors() throws Exception {
		String vehicleName = "My Vehicle";
		Position p = new Position(0,0);

		// prepare
		VehicleCommands commands = new VehicleCommandsImpl();
		
		commands.createVehicle(vehicleName, p);
		
		// assert
		assertThatThrownBy(() -> commands.moveVehicle(vehicleName, p)).isInstanceOf(IllegalMovementException.class);
		assertThatThrownBy(() -> commands.moveVehicle(vehicleName, null)).isInstanceOf(IllegalMovementException.class);
	}

	@Test
	void testMovementOfNonExistentVehicle() {
		assertThatThrownBy(() -> new VehicleCommandsImpl()
				.moveVehicle("I don't exist", new Position(2,1)))
				.isInstanceOf(VehicleDoesNotExistException.class);
	}

	@Test
	void testRemovalOfNonExistentVehicle() {
		assertThatThrownBy(() -> new VehicleCommandsImpl()
				.removeVehicle("I don't exist"))
				.isInstanceOf(VehicleDoesNotExistException.class);
	}
	

}
