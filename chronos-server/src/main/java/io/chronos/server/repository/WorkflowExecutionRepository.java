package io.chronos.server.repository;

import io.chronos.server.entity.WorkflowExecutionEntity;
import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

/**
 * Spring Data repository for {@link WorkflowExecutionEntity}.
 *
 * <p>The identifier type is {@code String} because the entity's primary key is
 * the workflow UUID stored as a string.
 */
public interface WorkflowExecutionRepository extends JpaRepository<WorkflowExecutionEntity, String> {

    /**
     * Reads the workflow row with a pessimistic write lock, serializing
     * concurrent event appends for the same workflow (used when allocating
     * sequence ids).
     *
     * @param workflowId the workflow id
     * @return the locked workflow, if present
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT wf FROM WorkflowExecutionEntity wf WHERE wf.workflowId = :workflowId")
    Optional<WorkflowExecutionEntity> findByIdForUpdate(@Param("workflowId") String workflowId);
}

