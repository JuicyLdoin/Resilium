package net.ldoin.resilium.definition;

import java.util.Objects;

public abstract class AbstractWorkflowStep implements WorkflowStepDefinition {

    private final String stepId;

    protected AbstractWorkflowStep() {
        this.stepId = StepIds.defaultId(getClass());
    }

    protected AbstractWorkflowStep(String stepId) {
        this.stepId = Objects.requireNonNull(stepId, "Step id cannot be null");
    }

    @Override
    public String getStepId() {
        return stepId;
    }
}