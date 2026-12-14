package io.chronos.demo.worker;

import io.chronos.client.TaskExecutor;
import io.chronos.client.WorkerRegistry;
import io.chronos.proto.TaskPayload;
import java.nio.charset.StandardCharsets;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Handles {@code RESERVE_INVENTORY} tasks. Simulates a warehouse API call with
 * a sleep, then reports success.
 */
@Slf4j
@Component
public class InventoryWorker implements TaskExecutor {

    public static final String TASK_TYPE = "RESERVE_INVENTORY";

    public InventoryWorker(WorkerRegistry workerRegistry) {
        workerRegistry.register(TASK_TYPE, this);
    }

    @Override
    public byte[] execute(TaskPayload payload) throws Exception {
        log.info("[InventoryWorker] Reserving inventory for task {} (workflow {})",
            payload.getTaskId(), payload.getWorkflowId());

        Thread.sleep(1_500L); // simulate warehouse API latency

        log.info("[InventoryWorker] Inventory reserved for task {}", payload.getTaskId());
        return "INVENTORY_RESERVED".getBytes(StandardCharsets.UTF_8);
    }
}
