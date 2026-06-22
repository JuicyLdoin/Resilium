package net.ldoin.resilium.storage;

import net.ldoin.resilium.api.StepEntry;
import net.ldoin.resilium.api.Workflow;

import java.util.List;
import java.util.Optional;
import java.time.Instant;

public interface WorkflowStorageProvider {

    void create(Workflow workflow);

    default List<Workflow> restoreUncompleted() {
        throw new UnsupportedOperationException("Workflow restore requires a definition resolver");
    }

    List<Workflow> restoreUncompleted(WorkflowDefinitionResolver resolver);

    default List<Workflow> claimUncompleted(WorkflowDefinitionResolver resolver, String ownerId, long leaseMillis) {
        return restoreUncompleted(resolver);
    }

    default List<Workflow> claimDueUncompleted(WorkflowDefinitionResolver resolver, String ownerId, long leaseMillis,
                                               Instant now, int limit) {
        return claimUncompleted(resolver, ownerId, leaseMillis).stream().limit(limit).toList();
    }

    default boolean claim(String workflowId, String ownerId, long leaseMillis) {
        return true;
    }

    default boolean renewClaim(String workflowId, String ownerId, long leaseMillis) {
        return true;
    }

    default void releaseClaim(String workflowId, String ownerId) {
    }

    default Optional<Workflow> find(String workflowId) {
        throw new UnsupportedOperationException("Workflow lookup requires a definition resolver");
    }

    Optional<Workflow> find(String workflowId, WorkflowDefinitionResolver resolver);

    void update(Workflow workflow);

    void update(Workflow workflow, StepEntry stepEntry);

    void delete(Workflow workflow);

    StepEntryStorageProvider getStepEntryStorageProvider();

}