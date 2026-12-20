package io.chronos.server.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.google.protobuf.ByteString;
import io.chronos.client.GrpcClientChannelFactory;
import io.chronos.client.TaskExecutionPipeline;
import io.chronos.client.WorkerPollingEngine;
import io.chronos.client.WorkerRegistry;
import io.chronos.server.domain.EventType;
import io.chronos.server.domain.WorkflowStatus;
import io.chronos.server.entity.EventHistoryEntity;
import io.chronos.server.entity.WorkflowExecutionEntity;
import io.chronos.server.repository.EventHistoryRepository;
import io.chronos.server.repository.WorkflowExecutionRepository;
import io.chronos.server.service.WorkflowService;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * End-to-end integration test: Testcontainers PostgreSQL + Kafka, a live
 * chronos-server Spring context, an in-process worker built from the
 * worker-client SDK, and a workflow driven to {@link WorkflowStatus#COMPLETED}.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Testcontainers
class WorkflowEndToEndTest {

    private static final String TASKS_TOPIC = "chronos.tasks.queue";
    private static final String PAY_TASK = "PAY_TASK";
    private static final String STOCK_TASK = "STOCK_TASK";

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
        .withDatabaseName("chronos_e2e")
        .withUsername("chronos")
        .withPassword("chronos");

    @Container
    static final KafkaContainer KAFKA =
        new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.1"));

    private static final int GRPC_PORT = findFreePort();

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "create-drop");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("grpc.server.port", () -> GRPC_PORT);

        createKafkaTopic(TASKS_TOPIC);
    }

    @Autowired
    private WorkflowService workflowService;

    @Autowired
    private WorkflowExecutionRepository workflowExecutionRepository;

    @Autowired
    private EventHistoryRepository eventHistoryRepository;

    private WorkerPollingEngine pollingEngine;

    @BeforeEach
    void startWorker() {
        WorkerRegistry registry = new WorkerRegistry();
        registry.register(PAY_TASK, payload -> "PAID".getBytes(StandardCharsets.UTF_8));
        registry.register(STOCK_TASK, payload -> "RESERVED".getBytes(StandardCharsets.UTF_8));

        GrpcClientChannelFactory channelFactory = new GrpcClientChannelFactory("localhost", GRPC_PORT);
        TaskExecutionPipeline pipeline = new TaskExecutionPipeline(registry, channelFactory);
        pollingEngine = new WorkerPollingEngine(channelFactory, pipeline)
            .withPollTimeoutMs(500)
            .withPollerCount(2);
        pollingEngine.start();
    }

    @AfterEach
    void stopWorker() {
        if (pollingEngine != null) {
            pollingEngine.stop();
        }
    }

    @Test
    @DisplayName("Workflow reaches COMPLETED end-to-end through Kafka, gRPC and the event store")
    void workflowReachesCompletedEndToEnd() {
        String workflowId = workflowService.startWorkflow(
            "E2E_WORKFLOW",
            ByteString.copyFromUtf8("{\"order\":\"e2e-1\"}"),
            List.of(PAY_TASK, STOCK_TASK));

        await().atMost(Duration.ofSeconds(60))
            .pollInterval(Duration.ofMillis(500))
            .untilAsserted(() -> {
                WorkflowExecutionEntity workflow =
                    workflowExecutionRepository.findById(workflowId).orElseThrow();
                assertThat(workflow.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
                assertThat(workflow.getEndTime()).isNotNull();
            });

        List<EventHistoryEntity> events =
            eventHistoryRepository.findAllByWorkflowIdOrderedBySequenceId(workflowId);

        assertThat(events).hasSize(5);
        assertThat(events).extracting(EventHistoryEntity::getEventType)
            .containsExactly(
                EventType.WORKFLOW_EXECUTION_STARTED,
                EventType.TASK_SCHEDULED,
                EventType.TASK_SCHEDULED,
                EventType.TASK_COMPLETED,
                EventType.TASK_COMPLETED);
    }

    private static void createKafkaTopic(String topic) {
        Map<String, Object> config = new HashMap<>();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(config)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create Kafka topic " + topic, e);
        }
    }

    private static int findFreePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}

