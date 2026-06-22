package net.ldoin.resilium.api;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

public class WorkflowContext {

    private final Workflow workflow;
    private final Map<String, StepEntry> steps;
    private final AtomicBoolean cancellationRequested;

    public WorkflowContext(Workflow workflow) {
        Objects.requireNonNull(workflow, "Workflow cannot be null");

        this.workflow = workflow;
        this.steps = workflow.getSteps().stream()
                .collect(Collectors.toMap(StepEntry::getId, Function.identity()));
        this.cancellationRequested = new AtomicBoolean(workflow.getMetadata().getCancellationRequestedAt() != null);

        Instant now = Instant.now();
        if (workflow.getMetadata().getCreatedAt() == null) {
            workflow.getMetadata().setCreatedAt(now);
        }

        workflow.getMetadata().setUpdatedAt(now);
        if (workflow.getMetadata().getState() == null) {
            workflow.getMetadata().setState(WorkflowState.CREATED);
        }

        for (StepEntry step : steps.values()) {
            if (step.getMetadata().getCreatedAt() == null) {
                step.getMetadata().setCreatedAt(now);
            }

            step.getMetadata().setUpdatedAt(now);
            if (step.getState() == null) {
                step.setState(StepState.CREATED);
            } else if (!step.isTerminal() && step.getState() != StepState.CREATED) {
                step.restore();
            }
        }
    }

    public synchronized Workflow getWorkflow() {
        return workflow;
    }

    public synchronized WorkflowData getData() {
        return workflow.getData();
    }

    public synchronized WorkflowContext putData(String key, String value) {
        workflow.getData().put(key, value);
        workflow.getMetadata().setUpdatedAt(Instant.now());
        return this;
    }

    public synchronized String getRequiredData(String key) {
        return workflow.getData().getRequired(key);
    }

    public synchronized void markWorkflowStarted() {
        Instant now = Instant.now();
        if (workflow.getMetadata().getStartedAt() == null) {
            workflow.getMetadata().setStartedAt(now);
        }

        workflow.getMetadata().setUpdatedAt(now);
        workflow.getMetadata().setCompletedAt(null);
        workflow.getMetadata().setNextExecutionAt(null);
        workflow.getMetadata().setState(WorkflowState.RUNNING);
    }

    public synchronized void markWorkflowSuspended(Instant nextExecutionAt) {
        Instant now = Instant.now();
        workflow.getMetadata()
                .setUpdatedAt(now)
                .setCompletedAt(null)
                .setNextExecutionAt(Objects.requireNonNull(nextExecutionAt, "nextExecutionAt cannot be null"))
                .setState(WorkflowState.SUSPENDED);
    }

    public synchronized void markWorkflowFinished(WorkflowState finalState) {
        if (finalState == null || !finalState.isTerminal()) {
            throw new IllegalArgumentException("Final workflow state must be terminal");
        }

        Instant now = Instant.now();
        workflow.getMetadata().setUpdatedAt(now);
        workflow.getMetadata().setCompletedAt(now);
        workflow.getMetadata().setNextExecutionAt(null);
        workflow.getMetadata().setState(finalState);
    }

    public synchronized void markWorkflowCancellationRequested() {
        if (cancellationRequested.compareAndSet(false, true)) {
            Instant now = Instant.now();
            workflow.getMetadata().setCancellationRequestedAt(now);
            workflow.getMetadata().setUpdatedAt(now);
        }
    }

    public synchronized boolean isCancellationRequested() {
        return cancellationRequested.get();
    }

    public synchronized void requestCancellation() {
        markWorkflowCancellationRequested();
    }

    public synchronized void markAsProcessing(String stepId) {
        StepEntry step = getRequiredStep(stepId);
        Instant now = Instant.now();
        step.setState(StepState.RUNNING);
        step.getMetadata().incrementAttemptCount();
        if (step.getMetadata().getStartedAt() == null) {
            step.getMetadata().setStartedAt(now);
        }

        step.getMetadata().setLastAttemptAt(now);
        step.getMetadata().setUpdatedAt(now);
        step.getMetadata().setCompletedAt(null);
        workflow.getMetadata().setUpdatedAt(now);
    }

    public synchronized Instant initializeStepSchedule(String stepId, Instant now) {
        StepEntry step = getRequiredStep(stepId);
        if (step.getMetadata().getNextExecutionAt() != null) {
            return step.getMetadata().getNextExecutionAt();
        }

        StepExecutionOptions options = step.getExecutionOptions();
        if (options.getNotBefore() == null && options.getSchedule() == null
                && options.getDelayAfterDependenciesMillis() == 0) {
            return null;
        }

        Instant nextExecutionAt = now.plusMillis(options.getDelayAfterDependenciesMillis());
        Instant notBefore;
        try {
            notBefore = options.resolveNotBefore(this);
        } catch (RuntimeException exception) {
            step.setException(exception);
            completeStep(stepId, StepState.FAILED, StepResult.ERROR);
            return null;
        }

        if (notBefore != null && notBefore.isAfter(nextExecutionAt)) {
            nextExecutionAt = notBefore;
        }

        step.getMetadata().setNextExecutionAt(nextExecutionAt).setUpdatedAt(now);
        if (nextExecutionAt.isAfter(now)) {
            step.setState(StepState.WAITING);
        }

        workflow.getMetadata().setUpdatedAt(now);
        return nextExecutionAt;
    }

    public synchronized void scheduleRetry(String stepId, Instant nextExecutionAt, Exception failure) {
        StepEntry step = getRequiredStep(stepId);
        Instant now = Instant.now();
        step.setState(StepState.WAITING);
        step.setResult(null);
        step.setException(failure);
        step.getMetadata()
                .setNextExecutionAt(Objects.requireNonNull(nextExecutionAt, "nextExecutionAt cannot be null"))
                .setUpdatedAt(now)
                .setCompletedAt(null);
        workflow.getMetadata().setUpdatedAt(now);
    }

    public synchronized boolean isAlreadyProcessed(String stepId) {
        StepEntry step = getRequiredStep(stepId);
        return step.getState() == StepState.RUNNING || step.isTerminal();
    }

    public synchronized void completeStep(String stepId, StepState finalState, StepResult finalResult) {
        if (finalState == null || finalResult == null) {
            throw new IllegalArgumentException("State and Result cannot be null upon step completion");
        }

        StepEntry step = getRequiredStep(stepId);
        Instant now = Instant.now();
        step.setState(finalState);
        step.setResult(finalResult);
        if (finalState == StepState.COMPLETED || finalState == StepState.SKIPPED) {
            step.setException(null);
        }

        step.getMetadata().setUpdatedAt(now);
        step.getMetadata().setNextExecutionAt(null);
        step.getMetadata().setCompletedAt(now);
        workflow.getMetadata().setUpdatedAt(now);
    }

    public synchronized boolean isStepFinished(String stepId) {
        return getRequiredStep(stepId).isTerminal();
    }

    public synchronized StepState getFinishedStepState(String stepId) {
        return getRequiredStep(stepId).getState();
    }

    public synchronized StepResult getFinishedStepResult(String stepId) {
        return getRequiredStep(stepId).getResult();
    }

    public synchronized void throwIfCancellationRequested() {
        if (isCancellationRequested()) {
            throw new IllegalStateException("Workflow cancellation requested");
        }
    }

    public synchronized WorkflowState resolveFinalState() {
        if (isCancellationRequested()) {
            return WorkflowState.CANCELLED;
        }

        boolean failed = steps.values().stream()
                .anyMatch(step -> step.getState() == StepState.FAILED || step.getState() == StepState.INTERRUPTED);
        return failed ? WorkflowState.FAILED : WorkflowState.COMPLETED;
    }

    private StepEntry getRequiredStep(String stepId) {
        StepEntry step = steps.get(stepId);
        if (step == null) {
            throw new IllegalArgumentException("Unknown step id: " + stepId);
        }

        return step;
    }
}