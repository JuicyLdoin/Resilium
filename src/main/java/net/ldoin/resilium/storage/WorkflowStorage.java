package net.ldoin.resilium.storage;

import net.ldoin.resilium.api.StepEntry;
import net.ldoin.resilium.api.Workflow;

import java.util.List;
import java.util.Optional;
import java.time.Instant;

public class WorkflowStorage {

    private final WorkflowStorageProvider provider;

    public WorkflowStorage(WorkflowStorageProvider provider) {
        this.provider = provider;
    }

    public void create(Workflow workflow) {
        provider.create(workflow);
    }

    public List<Workflow> restoreUncompleted() {
        return provider.restoreUncompleted();
    }

    public List<Workflow> restoreUncompleted(WorkflowDefinitionResolver resolver) {
        return provider.restoreUncompleted(resolver);
    }

    public List<Workflow> claimUncompleted(WorkflowDefinitionResolver resolver, String ownerId, long leaseMillis) {
        return provider.claimUncompleted(resolver, ownerId, leaseMillis);
    }

    public List<Workflow> claimDueUncompleted(WorkflowDefinitionResolver resolver, String ownerId, long leaseMillis,
                                              Instant now, int limit) {
        return provider.claimDueUncompleted(resolver, ownerId, leaseMillis, now, limit);
    }

    public boolean claim(String workflowId, String ownerId, long leaseMillis) {
        return provider.claim(workflowId, ownerId, leaseMillis);
    }

    public boolean renewClaim(String workflowId, String ownerId, long leaseMillis) {
        return provider.renewClaim(workflowId, ownerId, leaseMillis);
    }

    public void releaseClaim(String workflowId, String ownerId) {
        provider.releaseClaim(workflowId, ownerId);
    }

    public Optional<Workflow> find(String workflowId) {
        return provider.find(workflowId);
    }

    public Optional<Workflow> find(String workflowId, WorkflowDefinitionResolver resolver) {
        return provider.find(workflowId, resolver);
    }

    public void update(Workflow workflow) {
        provider.update(workflow);
    }

    public void delete(Workflow workflow) {
        provider.delete(workflow);
    }

    public void update(Workflow workflow, StepEntry stepEntry) {
        provider.update(workflow, stepEntry);
    }

    public StepEntryStorageProvider getStepEntryStorageProvider() {
        return provider.getStepEntryStorageProvider();
    }
}