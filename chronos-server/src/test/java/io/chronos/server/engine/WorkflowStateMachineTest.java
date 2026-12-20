package io.chronos.server.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import io.chronos.proto.HistoryEvent;
import io.chronos.proto.TaskCompleted;
import io.chronos.proto.TaskFailed;
import io.chronos.proto.TaskScheduled;
import io.chronos.proto.WorkflowExecutionStarted;
import io.chronos.server.domain.EventType;
import io.chronos.server.domain.WorkflowState;
import io.chronos.server.domain.WorkflowStatus;
import io.chronos.server.entity.EventHistoryEntity;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link WorkflowStateMachine} replay logic.
 */
class WorkflowStateMachineTest {

    private static final String WORKFLOW_ID = "wf-123";

    private final WorkflowStateMachine stateMachine = new WorkflowStateMachine();

    @Test
    @DisplayName("Empty history yields RUNNING")
    void emptyHistoryYieldsRunning() {
        WorkflowState state = stateMachine.replay(List.of());

        assertThat(state.status()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(state.scheduledTaskIds()).isEmpty();
        assertThat(state.completedTaskIds()).isEmpty();
        assertThat(state.failedTaskIds()).isEmpty();
        assertThat(state.isFinished()).isFalse();
    }

    @Test
    @DisplayName("Started workflow with no scheduled tasks stays RUNNING")
    void startedWithNoTasksStaysRunning() {
        WorkflowState state = stateMachine.replay(List.of(startedEvent(1)));

        assertThat(state.status()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(state.isFinished()).isFalse();
    }

    @Test
    @DisplayName("Started workflow with pending tasks is RUNNING")
    void pendingTasksIsRunning() {
        WorkflowState state = stateMachine.replay(List.of(
            startedEvent(1),
            scheduledEvent(2, "task-1"),
            scheduledEvent(3, "task-2")));

        assertThat(state.status()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(state.scheduledTaskIds()).containsExactlyInAnyOrder("task-1", "task-2");
        assertThat(state.completedTaskIds()).isEmpty();
        assertThat(state.isFinished()).isFalse();
    }

    @Test
    @DisplayName("Workflow is COMPLETED once every scheduled task completes")
    void completedWhenAllTasksCompleted() {
        WorkflowState state = stateMachine.replay(List.of(
            startedEvent(1),
            scheduledEvent(2, "task-1"),
            scheduledEvent(3, "task-2"),
            completedEvent(4, "task-1"),
            completedEvent(5, "task-2")));

        assertThat(state.status()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(state.completedTaskIds()).containsExactlyInAnyOrder("task-1", "task-2");
        assertThat(state.isFinished()).isTrue();
    }

    @Test
    @DisplayName("Workflow stays RUNNING while tasks remain outstanding")
    void staysRunningWhenPartiallyCompleted() {
        WorkflowState state = stateMachine.replay(List.of(
            startedEvent(1),
            scheduledEvent(2, "task-1"),
            scheduledEvent(3, "task-2"),
            completedEvent(4, "task-1")));

        assertThat(state.status()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(state.isFinished()).isFalse();
    }

    @Test
    @DisplayName("Any failed task fails the whole workflow")
    void anyFailureFailsWorkflow() {
        WorkflowState state = stateMachine.replay(List.of(
            startedEvent(1),
            scheduledEvent(2, "task-1"),
            scheduledEvent(3, "task-2"),
            completedEvent(4, "task-1"),
            failedEvent(5, "task-2")));

        assertThat(state.status()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(state.failedTaskIds()).containsExactlyInAnyOrder("task-2");
        assertThat(state.isFinished()).isTrue();
    }

    @Test
    @DisplayName("Replay is order-independent (defensive sorting by sequence id)")
    void replayIsOrderIndependent() {
        List<EventHistoryEntity> shuffled = List.of(
            completedEvent(4, "task-1"),
            scheduledEvent(2, "task-1"),
            completedEvent(5, "task-2"),
            scheduledEvent(3, "task-2"),
            startedEvent(1));

        WorkflowState state = stateMachine.replay(shuffled);

        assertThat(state.status()).isEqualTo(WorkflowStatus.COMPLETED);
    }

    @Test
    @DisplayName("Malformed payload is skipped without crashing the replay")
    void malformedPayloadIsSkipped() {
        EventHistoryEntity badEvent = EventHistoryEntity.builder()
            .workflowId(WORKFLOW_ID)
            .sequenceId(1L)
            .eventType(EventType.TASK_SCHEDULED)
            .eventPayload("{ this is not valid protobuf json")
            .build();

        WorkflowState state = stateMachine.replay(List.of(badEvent));

        assertThat(state.status()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(state.scheduledTaskIds()).isEmpty();
    }

    private EventHistoryEntity startedEvent(long seq) {
        return entity(seq, EventType.WORKFLOW_EXECUTION_STARTED,
            HistoryEvent.newBuilder()
                .setWorkflowExecutionStarted(WorkflowExecutionStarted.newBuilder()
                    .setWorkflowId(WORKFLOW_ID)
                    .setWorkflowType("ORDER_CHECKOUT"))
                .build());
    }

    private EventHistoryEntity scheduledEvent(long seq, String taskId) {
        return entity(seq, EventType.TASK_SCHEDULED,
            HistoryEvent.newBuilder()
                .setTaskScheduled(TaskScheduled.newBuilder()
                    .setTaskId(taskId)
                    .setTaskType("PROCESS_PAYMENT"))
                .build());
    }

    private EventHistoryEntity completedEvent(long seq, String taskId) {
        return entity(seq, EventType.TASK_COMPLETED,
            HistoryEvent.newBuilder()
                .setTaskCompleted(TaskCompleted.newBuilder().setTaskId(taskId))
                .build());
    }

    private EventHistoryEntity failedEvent(long seq, String taskId) {
        return entity(seq, EventType.TASK_FAILED,
            HistoryEvent.newBuilder()
                .setTaskFailed(TaskFailed.newBuilder()
                    .setTaskId(taskId)
                    .setErrorMessage("boom"))
                .build());
    }

    private EventHistoryEntity entity(long seq, EventType type, HistoryEvent event) {
        try {
            return EventHistoryEntity.builder()
                .workflowId(WORKFLOW_ID)
                .sequenceId(seq)
                .eventType(type)
                .eventPayload(JsonFormat.printer().print(event))
                .build();
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("Failed to serialize test event", e);
        }
    }
}
