package com.streamingsys;

import com.streamingsys.commands.CommandHandler;
import com.streamingsys.commands.VehicleCommands;
import com.streamingsys.commands.VehicleCommandsImpl;
import com.streamingsys.exception.IllegalMovementException;
import com.streamingsys.exception.VehicleDoesNotExistException;
import com.streamingsys.exception.VehicleNameAlreadyExistsException;
import com.streamingsys.model.Position;
import com.streamingsys.model.domain.Vehicle;
import com.streamingsys.model.query.VehicleDTO;
import com.streamingsys.queries.Query;
import com.streamingsys.queries.QueryImpl;
import com.streamingsys.queries.ReadRepository;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.*;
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
	Query query;

	@BeforeAll
	static void startKafka() {
		kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.0"));
		kafka.start();
		System.setProperty("bootstrap.servers", kafka.getBootstrapServers());
		admin = AdminClient.create(adminProps());
	}

	@AfterAll
	static void stopKafka() {
		if (kafka != null) kafka.stop();
		System.clearProperty("bootstrap.servers");
	}

	@BeforeEach
	void setUp() throws InterruptedException {
		ReadRepository.getReadRepository().deleteAll();
		System.setProperty("group.id", UUID.randomUUID().toString());
		try {
			admin.deleteTopics(List.of(CommandHandler.TOPIC_NAME)).all().get();
		} catch (Exception ignored) {}
		try {
			admin.createTopics(List.of(new NewTopic(CommandHandler.TOPIC_NAME, 1, (short) 1))).all().get();
		} catch (Exception ignored) {}
		
		await().atMost(5, SECONDS).until(() ->
				admin.listTopics().names().get().contains(CommandHandler.TOPIC_NAME)
		);
		Thread.sleep(150); // kafka needs a bit of a head-start :/
		query = new QueryImpl();
	}
	
	@AfterEach
	void tearDown() {
		((QueryImpl) query).stopConsuming();
	}

	static Stream<Arguments> illegalCreationArguments() {
		return Stream.of(
				Arguments.of("", new Position(0, 0)),
				Arguments.of(null, new Position(0, 0)),
				Arguments.of("Valid name", null)
		);
	}

	private static Properties adminProps() {
		Properties p = new Properties();
		p.put("bootstrap.servers", System.getProperty("bootstrap.servers"));
		return p;
	}

	// ==================== VEHICLE MOVEMENT TESTS ====================

	@Test
	@DisplayName("Vehicle position updates correctly after multiple moves")
	void testVehicleMovement() throws Exception {
		String vehicleName = "Beepington Boopington";
		Position p = new Position(0, 0);
		
		VehicleCommands commands = new VehicleCommandsImpl();

		commands.createVehicle(vehicleName, p);
		commands.moveVehicle(vehicleName, new Position(5, 5));
		commands.moveVehicle(vehicleName, new Position(2, 3));

		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNotNull();
			assertThat(dto.getName()).isEqualTo(vehicleName);
			assertThat(dto.getPosition()).isEqualByComparingTo(new Position(7, 8));
		});
	}

	@Test
	@DisplayName("Moving non-existent vehicle throws VehicleDoesNotExistException")
	void testMovementOfNonExistentVehicle() {
		VehicleCommands commands = new VehicleCommandsImpl();
		Position p = new Position(2, 1);

		assertThatThrownBy(() -> commands.moveVehicle("I don't exist", p))
				.isInstanceOf(VehicleDoesNotExistException.class);
	}

	@Test
	@DisplayName("Moving with zero or null vector throws IllegalMovementException")
	void testMovementWithIllegalVectors() throws Exception {
		String vehicleName = "My Vehicle";
		Position p = new Position(0, 0);

		VehicleCommands commands = new VehicleCommandsImpl();
		commands.createVehicle(vehicleName, p);

		assertThatThrownBy(() -> commands.moveVehicle(vehicleName, p)).isInstanceOf(IllegalMovementException.class);
		assertThatThrownBy(() -> commands.moveVehicle(vehicleName, null)).isInstanceOf(IllegalMovementException.class);
	}

	@Test
	@DisplayName("Cannot move a vehicle that has been removed")
	void testCannotMoveRemovedVehicle() throws Exception {
		VehicleCommands commands = new VehicleCommandsImpl();

		commands.createVehicle("Doomed Vehicle", new Position(0, 0));
		commands.removeVehicle("Doomed Vehicle");

		assertThatThrownBy(() -> commands.moveVehicle("Doomed Vehicle", new Position(1, 1)))
				.isInstanceOf(VehicleDoesNotExistException.class);
	}

	// ==================== VEHICLE CREATION TESTS ====================

	@ParameterizedTest()
	@MethodSource("illegalCreationArguments")
	@DisplayName("Creating vehicle with blank/null name or null position throws IllegalArgumentException")
	void testVehicleCreationWithInvalidArguments(String vehicleName, Position p) {
		VehicleCommands commands = new VehicleCommandsImpl();

		assertThatThrownBy(() -> commands.createVehicle(vehicleName, p)).isInstanceOf(IllegalArgumentException.class);
	}

	@Test
	@DisplayName("Creating vehicle with already existing name throws VehicleNameAlreadyExistsException")
	void testVehicleNameAlreadyExists() throws Exception {
		String vehicleName = "Vehicle that will already have existed";
		Position p = new Position(0, 0);

		VehicleCommands commands = new VehicleCommandsImpl();
		commands.createVehicle(vehicleName, p);

		assertThatThrownBy(() -> commands.createVehicle(vehicleName, p))
				.isInstanceOf(VehicleNameAlreadyExistsException.class);
	}

	@Test
	@DisplayName("Vehicle can be recreated after removal with fresh state")
	void testCreateRemoveRecreateVehicle() throws Exception {
		String vehicleName = "My Vehicle";
		Position p = new Position(0, 0);
		
		VehicleCommands commands = new VehicleCommandsImpl();

		commands.createVehicle(vehicleName, p);
		commands.moveVehicle(vehicleName, new Position(2, 2));
		commands.removeVehicle(vehicleName);

		commands.createVehicle(vehicleName, p);
		commands.moveVehicle(vehicleName, new Position(1, 1));
		commands.moveVehicle(vehicleName, new Position(2, 2));
		commands.moveVehicle(vehicleName, new Position(3, 3));
		commands.moveVehicle(vehicleName, new Position(4, 4));

		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNotNull();
			assertThat(dto.getName()).isEqualTo(vehicleName);
			assertThat(dto.getPosition()).isEqualByComparingTo(new Position(10, 10));
		});
	}
	
	// ==================== VEHICLE REMOVAL TESTS ====================

	@Test
	@DisplayName("Vehicle is removed from read model after deletion")
	void testVehicleDeletion() throws Exception {
		String vehicleName = "CAR";
		Position p = new Position(0, 0);
		
		VehicleCommands commands = new VehicleCommandsImpl();

		commands.createVehicle(vehicleName, p);
	
		await().atMost(35, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNotNull();
			assertThat(dto.getName()).isEqualTo(vehicleName);
			assertThat(dto.getPosition()).isEqualByComparingTo(p);
		});

		commands.removeVehicle(vehicleName);

		await().atMost(35, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNull();
		});
	}

	@Test
	@DisplayName("Removing non-existent vehicle throws VehicleDoesNotExistException")
	void testRemovalOfNonExistentVehicle() {
		VehicleCommands commands = new VehicleCommandsImpl();

		assertThatThrownBy(() -> commands.removeVehicle("I don't exist"))
				.isInstanceOf(VehicleDoesNotExistException.class);
	}

	@Test
	@DisplayName("Cannot remove an already removed vehicle")
	void testCannotDoubleRemoveVehicle() throws Exception {
		VehicleCommands commands = new VehicleCommandsImpl();

		commands.createVehicle("One-Time Vehicle", new Position(0, 0));
		commands.removeVehicle("One-Time Vehicle");

		assertThatThrownBy(() -> commands.removeVehicle("One-Time Vehicle"))
				.isInstanceOf(VehicleDoesNotExistException.class);
	}

	// ==================== QUERY TESTS ====================

	@Test
	@DisplayName("Query returns all vehicles at a specific position")
	void testGetVehiclesAtPosition() throws Exception {
		Position p = new Position(4, 5);
		String vehicleName = "Vehicle 1";
		
		VehicleCommands commands = new VehicleCommandsImpl();
		
		commands.createVehicle(vehicleName, p);

		commands.createVehicle("Vehicle 4", new Position(1, 1));
		commands.createVehicle("Vehicle 5", new Position(2, 3));


		await().atMost(20, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleAtPosition(p);
			assertThat(dto.getName()).isEqualTo(vehicleName);
		});
	}

	@Test
	@DisplayName("Query returns all existing vehicles")
	void testGetAllVehicles() throws Exception {
		VehicleCommands commands = new VehicleCommandsImpl();

		commands.createVehicle("HONK", new Position(1, 1));
		commands.createVehicle("HONK HONK", new Position(2, 3));

		await().atMost(10, SECONDS).untilAsserted(() -> {
			ArrayList<VehicleDTO> dtos = Collections.list(query.getVehicles());
			assertThat(dtos).hasSize(2);
		});
	}

	@Test
	@DisplayName("Query for non-existent vehicle returns null")
	void testQueryNonExistentVehicle() {
		VehicleDTO dto = query.getVehicleByName("Ghost Vehicle");
		assertThat(dto).isNull();
	}

	@Test
	@DisplayName("Query for position with no vehicles returns empty collection")
	void testQueryEmptyPosition() throws Exception {
		VehicleCommands commands = new VehicleCommandsImpl();

		commands.createVehicle("Lonely Vehicle", new Position(0, 0));

		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleAtPosition(new Position(99, 99));
			assertThat(dto).isNull();
		});
	}
	
	@Test
	@DisplayName("Vehicle gets removed after moving a maximum number of times")
	void testAutoRemovalOfVehicleAfterMaxMovements() throws Exception {
		VehicleCommands commands = new VehicleCommandsImpl();
		
		String vehicleName = "MY CAR 123";
		
		commands.createVehicle(vehicleName, new Position(0,0));
		
		for(int i = 0; i < Vehicle.MAX_MOVES-1; i++) {
			commands.moveVehicle(vehicleName, new Position(1,1));
		}

		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNotNull();
		});

		commands.moveVehicle(vehicleName, new Position(1,1));

		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNull();
		});
	}

	@Test
	@DisplayName("Vehicle gets removed after moving to a previously visited position")
	void testRemovalOfVehicleAfterVisitingAlreadyVisitedPosition() throws Exception {
		VehicleCommands commands = new VehicleCommandsImpl();

		String vehicleName = "MY CAR 123";

		commands.createVehicle(vehicleName, new Position(0,0));

		commands.moveVehicle(vehicleName, new Position(2,2));

		commands.moveVehicle(vehicleName, new Position(2,2));

		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNotNull();
		});

		commands.moveVehicle(vehicleName, new Position(-2,-2));

		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(vehicleName);
			assertThat(dto).isNull();
		});
	}
	
	@Test
	@DisplayName("Vehicle 1 gets removed when Vehicle 2 gets created in its position")
	void testRemovalOfVehicleOnCreationSamePosition() throws Exception {
		VehicleCommands commands = new VehicleCommandsImpl();
		
		String firstVehicleName = "Vehicle 1";
		String secondVehicleName = "Vehicle 2";
		
		Position p = new Position(0,0);
		
		commands.createVehicle(firstVehicleName, p);
		
		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(firstVehicleName);
			assertThat(dto).isNotNull();
			assertThat(dto.getPosition()).isEqualByComparingTo(p);
		});

		commands.createVehicle(secondVehicleName, p);

		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(firstVehicleName);
			assertThat(dto).isNull();

			var dto2 = query.getVehicleAtPosition(p);
			assertThat(dto2).isNotNull();
		});
	}

	@Test
	@DisplayName("Vehicle 1 gets removed when Vehicle 2 moves to its position")
	void testRemovalOfVehicleOnMovementSamePosition() throws Exception {
		VehicleCommands commands = new VehicleCommandsImpl();

		String firstVehicleName = "Vehicle 1";
		String secondVehicleName = "Vehicle 2";

		Position p = new Position(1,1);

		commands.createVehicle(firstVehicleName, p);

		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(firstVehicleName);
			assertThat(dto).isNotNull();
			assertThat(dto.getPosition()).isEqualByComparingTo(p);
		});

		commands.createVehicle(secondVehicleName, new Position(0,0));
		commands.moveVehicle(secondVehicleName, new Position(1,1));

		await().atMost(10, SECONDS).untilAsserted(() -> {
			VehicleDTO dto = query.getVehicleByName(firstVehicleName);
			assertThat(dto).isNull();

			var dto2 = query.getVehicleAtPosition(p);
			assertThat(dto2).isNotNull();
		});
	}
}