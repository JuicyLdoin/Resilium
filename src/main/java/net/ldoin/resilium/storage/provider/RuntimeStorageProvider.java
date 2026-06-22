package net.ldoin.resilium.storage.provider;

import net.ldoin.resilium.api.StepEntry;
import net.ldoin.resilium.api.StepState;
import net.ldoin.resilium.api.Workflow;
import net.ldoin.resilium.storage.StepEntryStorageProvider;
import net.ldoin.resilium.storage.WorkflowDefinitionResolver;
import net.ldoin.resilium.storage.WorkflowStorageProvider;
import net.ldoin.resilium.storage.exception.WorkflowOptimisticLockException;
import net.ldoin.resilium.storage.exception.WorkflowAlreadyExistsException;
import net.ldoin.resilium.storage.support.WorkflowStorageSupport;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.time.Instant;
import java.util.stream.Collectors;
import java.util.concurrent.ConcurrentHashMap;

public class RuntimeStorageProvider implements WorkflowStorageProvider {

    private final Map<String, Workflow> workflows;
    private final RuntimeStepEntryStorageProvider stepEntryStorageProvider;

    public RuntimeStorageProvider() {
        this.workflows = new ConcurrentHashMap<>();
        this.stepEntryStorageProvider = new RuntimeStepEntryStorageProvider();
    }

    @Override
    public synchronized void create(Workflow workflow) {
        if (workflows.containsKey(workflow.getId())) {
            throw new WorkflowAlreadyExistsException("Workflow already exists: " + workflow.getId());
        }

        workflow.getMetadata().setVersion(0);
        Workflow stored = WorkflowStorageSupport.copyWorkflow(workflow);
        workflows.put(workflow.getId(), stored);
        stepEntryStorageProvider.create(workflow.getId(), stored.getSteps());
    }

    @Override
    public List<Workflow> restoreUncompleted() {
        return workflows.values().stream()
                .map(WorkflowStorageSupport::copyWorkflow)
                .filter(this::hasUncompletedSteps)
                .collect(Collectors.toList());
    }

    @Override
    public List<Workflow> restoreUncompleted(WorkflowDefinitionResolver resolver) {
        return workflows.values().stream()
                .filter(this::hasUncompletedSteps)
                .map(workflow -> {
                    Workflow definition = resolver.resolve(workflow.getDefinitionId());
                    if (definition == null) {
                        return null;
                    }

                    Workflow restored = WorkflowStorageSupport.mergeStoredState(workflow.getId(), definition, stepEntryStorageProvider.restore(workflow.getId()));
                    WorkflowStorageSupport.applyWorkflowMetadata(restored, workflow.getMetadata());
                    WorkflowStorageSupport.applyWorkflowData(restored, workflow.getData());
                    return restored;
                })
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    @Override
    public List<Workflow> claimUncompleted(WorkflowDefinitionResolver resolver, String ownerId, long leaseMillis) {
        return claimDueUncompleted(resolver, ownerId, leaseMillis, Instant.now(), Integer.MAX_VALUE);
    }

    @Override
    public List<Workflow> claimDueUncompleted(WorkflowDefinitionResolver resolver, String ownerId, long leaseMillis,
                                              Instant now, int limit) {
        Instant expiresAt = now.plusMillis(leaseMillis);
        return workflows.values().stream()
                .filter(this::hasUncompletedSteps)
                .filter(workflow -> isDue(workflow, now))
                .filter(workflow -> isClaimAvailable(workflow, ownerId, now))
                .filter(workflow -> claim(workflow.getId(), ownerId, leaseMillis))
                .map(workflow -> {
                    Workflow definition = resolver.resolve(workflow.getDefinitionId());
                    if (definition == null) {
                        releaseClaim(workflow.getId(), ownerId);
                        return null;
                    }

                    Workflow restored = WorkflowStorageSupport.mergeStoredState(workflow.getId(), definition, stepEntryStorageProvider.restore(workflow.getId()));
                    WorkflowStorageSupport.applyWorkflowMetadata(restored, workflow.getMetadata());
                    WorkflowStorageSupport.applyWorkflowData(restored, workflow.getData());
                    restored.getMetadata().setClaimedBy(ownerId).setClaimExpiresAt(expiresAt);
                    return restored;
                })
                .filter(Objects::nonNull)
                .limit(limit)
                .collect(Collectors.toList());
    }

    @Override
    public boolean claim(String workflowId, String ownerId, long leaseMillis) {
        Workflow workflow = workflows.get(workflowId);
        if (workflow == null) {
            return false;
        }

        synchronized (workflow) {
            Instant now = Instant.now();
            if (!isClaimAvailable(workflow, ownerId, now)) {
                return false;
            }

            workflow.getMetadata()
                    .setClaimedBy(ownerId)
                    .setClaimExpiresAt(now.plusMillis(leaseMillis))
                    .setUpdatedAt(now)
                    .incrementVersion();
            return true;
        }
    }

    @Override
    public boolean renewClaim(String workflowId, String ownerId, long leaseMillis) {
        Workflow workflow = workflows.get(workflowId);
        if (workflow == null) {
            return false;
        }

        synchronized (workflow) {
            if (!ownerId.equals(workflow.getMetadata().getClaimedBy())) {
                return false;
            }

            Instant now = Instant.now();
            workflow.getMetadata()
                    .setClaimExpiresAt(now.plusMillis(leaseMillis))
                    .setUpdatedAt(now)
                    .incrementVersion();
            return true;
        }
    }

    @Override
    public void releaseClaim(String workflowId, String ownerId) {
        Workflow workflow = workflows.get(workflowId);
        if (workflow == null) {
            return;
        }

        synchronized (workflow) {
            if (ownerId.equals(workflow.getMetadata().getClaimedBy())) {
                workflow.getMetadata()
                        .setClaimedBy(null)
                        .setClaimExpiresAt(null)
                        .setUpdatedAt(Instant.now())
                        .incrementVersion();
            }
        }
    }

    @Override
    public Optional<Workflow> find(String workflowId) {
        Workflow workflow = workflows.get(workflowId);
        return workflow == null ? Optional.empty() : Optional.of(WorkflowStorageSupport.copyWorkflow(workflow));
    }

    @Override
    public Optional<Workflow> find(String workflowId, WorkflowDefinitionResolver resolver) {
        Workflow stored = workflows.get(workflowId);
        if (stored == null) {
            return Optional.empty();
        }

        Workflow definition = resolver.resolve(stored.getDefinitionId());
        if (definition == null) {
            return Optional.empty();
        }

        Workflow restored = WorkflowStorageSupport.mergeStoredState(stored.getId(), definition, stepEntryStorageProvider.restore(stored.getId()));
        WorkflowStorageSupport.applyWorkflowMetadata(restored, stored.getMetadata());
        WorkflowStorageSupport.applyWorkflowData(restored, stored.getData());
        return Optional.of(restored);
    }

    @Override
    public void update(Workflow workflow) {
        Workflow stored = getRequiredStored(workflow.getId());
        synchronized (stored) {
            ensureVersionMatches(workflow, stored);
            workflow.getMetadata().incrementVersion();
            Workflow replacement = WorkflowStorageSupport.copyWorkflow(workflow);
            workflows.put(workflow.getId(), replacement);
            stepEntryStorageProvider.replace(workflow.getId(), replacement.getSteps());
        }
    }

    @Override
    public void update(Workflow workflow, StepEntry stepEntry) {
        Workflow stored = getRequiredStored(workflow.getId());
        synchronized (stored) {
            ensureVersionMatches(workflow, stored);
            workflow.getMetadata().incrementVersion();
        WorkflowStorageSupport.applyWorkflowMetadata(stored, workflow.getMetadata());
        stored.getData().putAll(workflow.getData().asMap());
        stored.findStep(stepEntry.getId())
                .ifPresent(saved -> {
                    saved.setState(stepEntry.getState());
                    saved.setResult(stepEntry.getResult());
                    saved.setException(stepEntry.getException());
                    saved.getMetadata()
                            .setAttemptCount(stepEntry.getMetadata().getAttemptCount())
                            .setCreatedAt(stepEntry.getMetadata().getCreatedAt())
                            .setStartedAt(stepEntry.getMetadata().getStartedAt())
                            .setLastAttemptAt(stepEntry.getMetadata().getLastAttemptAt())
                            .setNextExecutionAt(stepEntry.getMetadata().getNextExecutionAt())
                            .setUpdatedAt(stepEntry.getMetadata().getUpdatedAt())
                            .setCompletedAt(stepEntry.getMetadata().getCompletedAt());
                });
        stepEntryStorageProvider.update(workflow.getId(), stepEntry);
        }
    }

    @Override
    public void delete(Workflow workflow) {
        workflows.remove(workflow.getId());
        stepEntryStorageProvider.delete(workflow.getId());
    }

    @Override
    public StepEntryStorageProvider getStepEntryStorageProvider() {
        return stepEntryStorageProvider;
    }

    private boolean hasUncompletedSteps(Workflow workflow) {
        return workflow.getSteps().stream().anyMatch(step -> step.getState() == null || !step.getState().isTerminal());
    }

    private boolean isClaimAvailable(Workflow workflow, String ownerId, Instant now) {
        String claimedBy = workflow.getMetadata().getClaimedBy();
        if (claimedBy == null) {
            return true;
        }

        Instant claimExpiresAt = workflow.getMetadata().getClaimExpiresAt();
        return claimExpiresAt == null || claimExpiresAt.isBefore(now);
    }

    private boolean isDue(Workflow workflow, Instant now) {
        Instant nextExecutionAt = workflow.getMetadata().getNextExecutionAt();
        return nextExecutionAt == null || !nextExecutionAt.isAfter(now);
    }

    private Workflow getRequiredStored(String workflowId) {
        Workflow stored = workflows.get(workflowId);
        if (stored == null) {
            throw new IllegalStateException("Workflow does not exist: " + workflowId);
        }

        return stored;
    }

    private void ensureVersionMatches(Workflow workflow, Workflow stored) {
        if (workflow.getMetadata().getVersion() != stored.getMetadata().getVersion()) {
            throw new WorkflowOptimisticLockException(
                    "Workflow '" + workflow.getId() + "' update conflict. Expected version "
                            + workflow.getMetadata().getVersion() + " but found " + stored.getMetadata().getVersion()
            );
        }
    }
}