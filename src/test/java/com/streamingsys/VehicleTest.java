package com.streamingsys;

import com.streamingsys.commands.CommandHandler;
import com.streamingsys.commands.VehicleCommands;
import com.streamingsys.commands.VehicleCommandsImpl;
import com.streamingsys.model.Position;
import com.streamingsys.model.query.VehicleDTO;
import com.streamingsys.queries.Query;
import com.streamingsys.queries.QueryImpl;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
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
		List<NewTopic> topics = List.of(
				new NewTopic(CommandHandler.TOPIC_NAME, 1, (short) 1)
		);
		try {
			admin.createTopics(topics).all().get();
		} catch (Exception ignored) { /* topics may already exist */ }
	}
	
	@AfterAll
	static void stopKafka() {
		if (kafka != null) kafka.stop();
		System.clearProperty("bootstrap.servers");
	}
	
	@BeforeEach
	void setUp() {
		System.setProperty("group.id", UUID.randomUUID().toString());
	}
	
	private static Properties adminProps() {
		Properties p = new Properties();
		p.put("bootstrap.servers", System.getProperty("bootstrap.servers"));
		return p;
	}

	@Test
	void testVehicleCreation() throws Exception {
		String vehicleName = "Beep Boop";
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

}
