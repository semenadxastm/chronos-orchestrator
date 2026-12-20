package io.chronos.server.repository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.chronos.server.domain.EventType;
import io.chronos.server.domain.WorkflowStatus;
import io.chronos.server.entity.EventHistoryEntity;
import io.chronos.server.entity.WorkflowExecutionEntity;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Integration tests for the event store repositories against a real ephemeral
 * PostgreSQL instance (Testcontainers).
 */
@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers
class EventStoreRepositoryTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
        .withDatabaseName("chronos_test")
        .withUsername("chronos")
        .withPassword("chronos");

    @DynamicPropertySource
    static void datasourceProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "create-drop");
    }

    @Autowired
    private WorkflowExecutionRepository workflowExecutionRepository;

    @Autowired
    private EventHistoryRepository eventHistoryRepository;

    @Test
    @DisplayName("Workflow execution is persisted, updated and retrieved by id")
    void workflowExecutionRoundTrip() {
        workflowExecutionRepository.save(WorkflowExecutionEntity.builder()
            .workflowId("wf-1")
            .workflowType("ORDER_CHECKOUT")
            .status(WorkflowStatus.RUNNING)
            .build());

        WorkflowExecutionEntity found = workflowExecutionRepository.findById("wf-1").orElseThrow();
        assertThat(found.getWorkflowType()).isEqualTo("ORDER_CHECKOUT");
        assertThat(found.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(found.getStartTime()).isNotNull(); // defaulted by @PrePersist

        found.setStatus(WorkflowStatus.COMPLETED);
        found.setEndTime(Instant.now());
        workflowExecutionRepository.save(found);

        WorkflowExecutionEntity updated = workflowExecutionRepository.findById("wf-1").orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(updated.getEndTime()).isNotNull();
    }

    @Test
    @DisplayName("Events are appended and fetched ordered by sequence id")
    void eventsAppendedAndFetchedBySequence() {
        workflowExecutionRepository.save(WorkflowExecutionEntity.builder()
            .workflowId("wf-2")
            .workflowType("ORDER_CHECKOUT")
            .status(WorkflowStatus.RUNNING)
            .build());

        // Persist out of order to prove ordering comes from the query.
        eventHistoryRepository.save(event("wf-2", 3L, EventType.TASK_COMPLETED, "{\"taskId\":\"t3\"}"));
        eventHistoryRepository.save(event("wf-2", 1L, EventType.WORKFLOW_EXECUTION_STARTED, "{\"workflowId\":\"wf-2\"}"));
        eventHistoryRepository.save(event("wf-2", 2L, EventType.TASK_SCHEDULED, "{\"taskId\":\"t2\"}"));

        List<EventHistoryEntity> events =
            eventHistoryRepository.findAllByWorkflowIdOrderedBySequenceId("wf-2");

        assertThat(events).hasSize(3);
        assertThat(events).extracting(EventHistoryEntity::getSequenceId)
            .containsExactly(1L, 2L, 3L);
        assertThat(events).extracting(EventHistoryEntity::getEventType)
            .containsExactly(
                EventType.WORKFLOW_EXECUTION_STARTED,
                EventType.TASK_SCHEDULED,
                EventType.TASK_COMPLETED);

        // jsonb payload round-trips as a JSON string
        assertThat(events.get(1).getEventPayload()).contains("taskId").contains("t2");

        assertThat(eventHistoryRepository.findMaxSequenceIdByWorkflowId("wf-2")).isEqualTo(3L);
        assertThat(eventHistoryRepository.findMaxSequenceIdByWorkflowId("missing")).isZero();
    }

    @Test
    @DisplayName("Appending an event for an unknown workflow violates the FK")
    void eventRequiresExistingWorkflow() {
        EventHistoryEntity orphan = event("does-not-exist", 1L, EventType.TASK_SCHEDULED, "{}");

        assertThatThrownBy(() -> eventHistoryRepository.saveAndFlush(orphan))
            .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    @DisplayName("Duplicate sequence id for the same workflow is rejected")
    void duplicateSequenceRejected() {
        workflowExecutionRepository.save(WorkflowExecutionEntity.builder()
            .workflowId("wf-3")
            .workflowType("ORDER_CHECKOUT")
            .status(WorkflowStatus.RUNNING)
            .build());
        eventHistoryRepository.saveAndFlush(event("wf-3", 1L, EventType.TASK_SCHEDULED, "{}"));

        assertThatThrownBy(() -> eventHistoryRepository
            .saveAndFlush(event("wf-3", 1L, EventType.TASK_SCHEDULED, "{}")))
            .isInstanceOf(DataIntegrityViolationException.class);
    }

    private EventHistoryEntity event(String workflowId, long seq, EventType type, String payload) {
        return EventHistoryEntity.builder()
            .workflowId(workflowId)
            .sequenceId(seq)
            .eventType(type)
            .eventPayload(payload)
            .eventTime(Instant.now())
            .build();
    }
}
