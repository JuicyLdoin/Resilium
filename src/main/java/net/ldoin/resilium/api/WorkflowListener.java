package net.ldoin.resilium.api;

import java.time.Instant;

public interface WorkflowListener {

    default void onWorkflowStart(Workflow workflow) {
    }

    default void onStepStart(Workflow workflow, StepEntry stepEntry) {
    }

    default void onStepScheduled(Workflow workflow, StepEntry stepEntry) {
    }

    default void onStepRetry(Workflow workflow, StepEntry stepEntry, int nextAttempt, Exception failure) {
    }

    default void onStepFinish(Workflow workflow, StepEntry stepEntry) {
    }

    default void onWorkflowCancelled(Workflow workflow) {
    }

    default void onWorkflowSuspended(Workflow workflow, Instant nextExecutionAt) {
    }

    default void onWorkflowFinish(Workflow workflow) {
    }
}