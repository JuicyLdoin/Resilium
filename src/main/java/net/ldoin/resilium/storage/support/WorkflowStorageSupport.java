package net.ldoin.resilium.storage.support;

import net.ldoin.resilium.api.StepDepend;
import net.ldoin.resilium.api.StepEntry;
import net.ldoin.resilium.api.StepExecutionOptions;
import net.ldoin.resilium.api.StepMetadata;
import net.ldoin.resilium.api.Workflow;
import net.ldoin.resilium.api.WorkflowData;
import net.ldoin.resilium.api.WorkflowExecutionOptions;
import net.ldoin.resilium.api.WorkflowMetadata;
import net.ldoin.resilium.storage.StoredStepEntry;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

public final class WorkflowStorageSupport {

    private WorkflowStorageSupport() {
    }

    public static Workflow copyWorkflow(Workflow workflow) {
        Objects.requireNonNull(workflow, "Workflow cannot be null");

        List<StepEntry> copiedSteps = workflow.getSteps().stream()
                .map(WorkflowStorageSupport::copyStepEntry)
                .collect(Collectors.toList());
        return new Workflow(
                workflow.getId(),
                workflow.getDefinitionId(),
                copiedSteps,
                copyWorkflowExecutionOptions(workflow.getExecutionOptions()),
                copyWorkflowMetadata(workflow.getMetadata()),
                copyWorkflowData(workflow.getData())
        );
    }

    public static Workflow copyWorkflowDefinition(Workflow workflow) {
        Objects.requireNonNull(workflow, "Workflow cannot be null");

        List<StepEntry> copiedSteps = workflow.getSteps().stream()
                .map(step -> new StepEntry(
                        step.getId(),
                        step.getStep(),
                        step.getDepends().stream()
                                .map(depend -> new StepDepend(depend.getId(), depend.getState(), depend.getResult()))
                                .collect(Collectors.toList()),
                        copyStepExecutionOptions(step.getExecutionOptions()),
                        new StepMetadata()
                ))
                .collect(Collectors.toList());
        return new Workflow(
                workflow.getDefinitionId(),
                workflow.getDefinitionId(),
                copiedSteps,
                copyWorkflowExecutionOptions(workflow.getExecutionOptions()),
                new WorkflowMetadata(),
                copyWorkflowData(workflow.getData())
        );
    }

    public static StepEntry copyStepEntry(StepEntry stepEntry) {
        Objects.requireNonNull(stepEntry, "StepEntry cannot be null");

        List<StepDepend> depends = stepEntry.getDepends().stream()
                .map(WorkflowStorageSupport::copyDepend)
                .collect(Collectors.toList());

        StepEntry copy = new StepEntry(
                stepEntry.getId(),
                stepEntry.getStep(),
                depends,
                copyStepExecutionOptions(stepEntry.getExecutionOptions()),
                copyStepMetadata(stepEntry.getMetadata())
        );
        if (stepEntry.getState() != null) {
            copy.setState(stepEntry.getState());
        }

        copy.setResult(stepEntry.getResult());
        copy.setException(stepEntry.getException());
        return copy;
    }

    public static StepDepend copyDepend(StepDepend depend) {
        StepDepend copy = new StepDepend(depend.getId(), depend.getState(), depend.getResult());
        copy.setPassed(depend.isPassed());
        return copy;
    }

    public static StoredStepEntry toStoredStepEntry(StepEntry stepEntry) {
        String exceptionType = stepEntry.getException() == null ? null : stepEntry.getException().getClass().getName();
        String exceptionMessage = stepEntry.getException() == null ? null : stepEntry.getException().getMessage();
        List<StepDepend> depends = stepEntry.getDepends().stream()
                .map(WorkflowStorageSupport::copyDepend)
                .collect(Collectors.toList());
        return new StoredStepEntry(
                stepEntry.getId(),
                stepEntry.getState(),
                stepEntry.getResult(),
                exceptionType,
                exceptionMessage,
                depends,
                stepEntry.getMetadata().getAttemptCount(),
                stepEntry.getMetadata().getCreatedAt(),
                stepEntry.getMetadata().getStartedAt(),
                stepEntry.getMetadata().getLastAttemptAt(),
                stepEntry.getMetadata().getNextExecutionAt(),
                stepEntry.getMetadata().getUpdatedAt(),
                stepEntry.getMetadata().getCompletedAt()
        );
    }

    public static Workflow mergeStoredState(Workflow definition, List<StoredStepEntry> storedEntries) {
        return mergeStoredState(definition.getId(), definition, storedEntries);
    }

    public static Workflow mergeStoredState(String runId, Workflow definition, List<StoredStepEntry> storedEntries) {
        Objects.requireNonNull(definition, "Workflow definition cannot be null");

        List<StepEntry> mergedSteps = new ArrayList<>();
        for (StepEntry definitionStep : definition.getSteps()) {
            StepEntry merged = copyStepEntry(definitionStep);
            storedEntries.stream()
                    .filter(entry -> entry.getId().equals(definitionStep.getId()))
                    .findFirst()
                    .ifPresent(stored -> applyStoredState(merged, stored));
            mergedSteps.add(merged);
        }

        return new Workflow(
                runId,
                definition.getDefinitionId(),
                mergedSteps,
                copyWorkflowExecutionOptions(definition.getExecutionOptions()),
                copyWorkflowMetadata(definition.getMetadata()),
                copyWorkflowData(definition.getData())
        );
    }

    public static void applyWorkflowMetadata(Workflow target, WorkflowMetadata metadata) {
        target.getMetadata()
                .setCreatedAt(metadata.getCreatedAt())
                .setStartedAt(metadata.getStartedAt())
                .setUpdatedAt(metadata.getUpdatedAt())
                .setCompletedAt(metadata.getCompletedAt())
                .setCancellationRequestedAt(metadata.getCancellationRequestedAt())
                .setNextExecutionAt(metadata.getNextExecutionAt())
                .setClaimedBy(metadata.getClaimedBy())
                .setClaimExpiresAt(metadata.getClaimExpiresAt())
                .setState(metadata.getState())
                .setVersion(metadata.getVersion());
    }

    public static void applyWorkflowData(Workflow target, WorkflowData data) {
        target.getData().putAll(data.asMap());
    }

    public static Workflow withRunId(Workflow workflow, String runId) {
        Workflow copy = copyWorkflowDefinition(workflow);
        return new Workflow(
                runId,
                workflow.getDefinitionId(),
                copy.getSteps(),
                copy.getExecutionOptions(),
                copy.getMetadata(),
                copy.getData()
        );
    }

    private static void applyStoredState(StepEntry stepEntry, StoredStepEntry stored) {
        if (!stored.getDepends().isEmpty()) {
            stepEntry.getDepends().forEach(currentDepend -> stored.getDepends().stream()
                    .filter(savedDepend -> savedDepend.getId().equals(currentDepend.getId()))
                    .findFirst()
                    .ifPresent(savedDepend -> {
                        currentDepend.setState(savedDepend.getState());
                        currentDepend.setResult(savedDepend.getResult());
                        currentDepend.setPassed(savedDepend.isPassed());
                    }));
        }

        if (stored.getState() != null) {
            stepEntry.setState(stored.getState());
        }

        stepEntry.getMetadata()
                .setAttemptCount(stored.getAttemptCount())
                .setCreatedAt(stored.getCreatedAt())
                .setStartedAt(stored.getStartedAt())
                .setLastAttemptAt(stored.getLastAttemptAt())
                .setNextExecutionAt(stored.getNextExecutionAt())
                .setUpdatedAt(stored.getUpdatedAt())
                .setCompletedAt(stored.getCompletedAt());
        stepEntry.setResult(stored.getResult());
        if (stored.getExceptionMessage() != null || stored.getExceptionType() != null) {
            stepEntry.setException(new IllegalStateException(buildExceptionMessage(stored)));
        }
    }

    private static String buildExceptionMessage(StoredStepEntry stored) {
        if (stored.getExceptionType() == null) {
            return stored.getExceptionMessage();
        }

        if (stored.getExceptionMessage() == null || stored.getExceptionMessage().isBlank()) {
            return stored.getExceptionType();
        }

        return stored.getExceptionType() + ": " + stored.getExceptionMessage();
    }

    private static WorkflowExecutionOptions copyWorkflowExecutionOptions(WorkflowExecutionOptions options) {
        return new WorkflowExecutionOptions(options.getOnError(), options.getOnInterrupted(), options.getMaxParallelism());
    }

    private static WorkflowMetadata copyWorkflowMetadata(WorkflowMetadata metadata) {
        return new WorkflowMetadata()
                .setCreatedAt(metadata.getCreatedAt())
                .setStartedAt(metadata.getStartedAt())
                .setUpdatedAt(metadata.getUpdatedAt())
                .setCompletedAt(metadata.getCompletedAt())
                .setCancellationRequestedAt(metadata.getCancellationRequestedAt())
                .setNextExecutionAt(metadata.getNextExecutionAt())
                .setClaimedBy(metadata.getClaimedBy())
                .setClaimExpiresAt(metadata.getClaimExpiresAt())
                .setState(metadata.getState())
                .setVersion(metadata.getVersion());
    }

    private static StepExecutionOptions copyStepExecutionOptions(StepExecutionOptions options) {
        StepExecutionOptions copy = new StepExecutionOptions(
                options.getRetryPolicy(),
                options.getTimeoutMillis(),
                options.getNotBefore(),
                options.getDelayAfterDependenciesMillis()
        );
        if (options.getSchedule() != null) {
            copy.setSchedule(options.getSchedule());
        }

        return copy;
    }

    private static StepMetadata copyStepMetadata(StepMetadata metadata) {
        return new StepMetadata()
                .setAttemptCount(metadata.getAttemptCount())
                .setCreatedAt(metadata.getCreatedAt())
                .setStartedAt(metadata.getStartedAt())
                .setLastAttemptAt(metadata.getLastAttemptAt())
                .setNextExecutionAt(metadata.getNextExecutionAt())
                .setUpdatedAt(metadata.getUpdatedAt())
                .setCompletedAt(metadata.getCompletedAt());
    }

    private static WorkflowData copyWorkflowData(WorkflowData data) {
        return new WorkflowData(data.asMap());
    }
}