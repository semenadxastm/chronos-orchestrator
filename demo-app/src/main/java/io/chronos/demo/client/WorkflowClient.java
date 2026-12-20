package io.chronos.demo.client;

import com.google.protobuf.ByteString;
import io.chronos.client.GrpcClientChannelFactory;
import io.chronos.demo.worker.InventoryWorker;
import io.chronos.demo.worker.PaymentWorker;
import io.chronos.proto.StartWorkflowRequest;
import io.chronos.proto.StartWorkflowResponse;
import io.chronos.proto.TaskServiceGrpc;
import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * gRPC client for the chronos-server, used to start new workflows.
 */
@Slf4j
@Service
public class WorkflowClient {

    public static final String ORDER_CHECKOUT_WORKFLOW = "ORDER_CHECKOUT";

    private final TaskServiceGrpc.TaskServiceBlockingStub stub;

    public WorkflowClient(GrpcClientChannelFactory channelFactory) {
        this.stub = TaskServiceGrpc.newBlockingStub(channelFactory.getChannel());
    }

    /**
     * Starts an {@code ORDER_CHECKOUT} workflow that schedules PROCESS_PAYMENT
     * and RESERVE_INVENTORY tasks.
     *
     * @param orderJson the serialized order, used as the workflow input
     * @return the id of the new workflow execution
     */
    public String startOrderCheckout(String orderJson) {
        try {
            StartWorkflowResponse response = stub.startWorkflow(
                StartWorkflowRequest.newBuilder()
                    .setWorkflowType(ORDER_CHECKOUT_WORKFLOW)
                    .setInput(ByteString.copyFromUtf8(orderJson))
                    .addTaskTypes(PaymentWorker.TASK_TYPE)
                    .addTaskTypes(InventoryWorker.TASK_TYPE)
                    .build());
            log.info("Started {} workflow {}", ORDER_CHECKOUT_WORKFLOW, response.getWorkflowId());
            return response.getWorkflowId();
        } catch (StatusRuntimeException e) {
            log.error("Failed to start {} workflow: {}", ORDER_CHECKOUT_WORKFLOW, e.getStatus(), e);
            throw new IllegalStateException("Failed to start checkout workflow", e);
        }
    }
}
