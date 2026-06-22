package net.ldoin.resilium.api;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.time.Instant;

public class Workflow {

    private final String id;
    private final String definitionId;
    private final List<StepEntry> steps;
    private final WorkflowExecutionOptions executionOptions;
    private final WorkflowMetadata metadata;
    private final WorkflowData data;

    public Workflow(String id) {
        this(id, Collections.emptyList());
    }

    public Workflow(String id, List<StepEntry> steps) {
        this(id, id, steps, new WorkflowExecutionOptions(), new WorkflowMetadata(), new WorkflowData());
    }

    public Workflow(String id, List<StepEntry> steps, WorkflowExecutionOptions executionOptions, WorkflowMetadata metadata) {
        this(id, id, steps, executionOptions, metadata, new WorkflowData());
    }

    public Workflow(String id, String definitionId, List<StepEntry> steps, WorkflowExecutionOptions executionOptions,
                    WorkflowMetadata metadata, WorkflowData data) {
        this.id = Objects.requireNonNull(id, "ID cannot be null");
        this.definitionId = Objects.requireNonNull(definitionId, "Definition ID cannot be null");
        this.steps = Objects.requireNonNull(steps, "Steps cannot be null");
        this.executionOptions = Objects.requireNonNull(executionOptions, "Execution options cannot be null");
        this.metadata = Objects.requireNonNull(metadata, "Metadata cannot be null");
        this.data = Objects.requireNonNull(data, "Data cannot be null");
    }

    public String getId() {
        return id;
    }

    public String getDefinitionId() {
        return definitionId;
    }

    public List<StepEntry> getSteps() {
        return Collections.unmodifiableList(steps);
    }

    public WorkflowExecutionOptions getExecutionOptions() {
        return executionOptions;
    }

    public WorkflowMetadata getMetadata() {
        return metadata;
    }

    public WorkflowData getData() {
        return data;
    }

    public WorkflowState getState() {
        return metadata.getState();
    }

    public boolean isTerminal() {
        return metadata.getState() != null && metadata.getState().isTerminal();
    }

    public Optional<Instant> getNextExecutionAt() {
        return Optional.ofNullable(metadata.getNextExecutionAt());
    }

    public Optional<StepEntry> findStep(String stepId) {
        return steps.stream()
                .filter(step -> step.getId().equals(stepId))
                .findFirst();
    }
}