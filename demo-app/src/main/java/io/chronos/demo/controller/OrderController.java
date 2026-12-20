package io.chronos.demo.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.chronos.demo.client.WorkflowClient;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * REST entry point that acts as a workflow client.
 */
@Slf4j
@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final WorkflowClient workflowClient;
    private final ObjectMapper objectMapper;

    public OrderController(WorkflowClient workflowClient, ObjectMapper objectMapper) {
        this.workflowClient = workflowClient;
        this.objectMapper = objectMapper;
    }

    /**
     * Starts a new order checkout workflow. The order JSON is passed to the
     * server as the workflow input; the server schedules the PROCESS_PAYMENT
     * and RESERVE_INVENTORY tasks.
     *
     * @return 202 with the new workflow id
     */
    @PostMapping("/checkout")
    public ResponseEntity<CheckoutResponse> checkout(@RequestBody Map<String, Object> order) {
        try {
            String orderJson = objectMapper.writeValueAsString(order);
            String workflowId = workflowClient.startOrderCheckout(orderJson);
            log.info("Checkout workflow {} started", workflowId);
            return ResponseEntity.accepted().body(new CheckoutResponse(workflowId, "RUNNING"));
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize order payload", e);
            throw new ResponseStatusException(
                HttpStatus.INTERNAL_SERVER_ERROR, "Failed to serialize order payload", e);
        }
    }

    public record CheckoutResponse(String workflowId, String status) {
    }
}
