package net.ldoin.resilium.api;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

public class StepEntry {

    private final String id;
    private final Step step;
    private final List<StepDepend> depends;
    private final StepExecutionOptions executionOptions;
    private final StepMetadata metadata;

    private StepState state;
    private StepResult result;
    private Exception exception;

    public StepEntry(String id, Step step) {
        this(id, step, Collections.emptyList());
    }

    public StepEntry(String id, Step step, List<StepDepend> depends) {
        this(id, step, depends, new StepExecutionOptions(), new StepMetadata());
    }

    public StepEntry(String id, Step step, List<StepDepend> depends, StepExecutionOptions executionOptions, StepMetadata metadata) {
        this.id = Objects.requireNonNull(id, "ID cannot be null");
        this.step = Objects.requireNonNull(step, "Step cannot be null");
        this.depends = Objects.requireNonNull(depends, "Depends cannot be null");
        this.executionOptions = Objects.requireNonNull(executionOptions, "Execution options cannot be null");
        this.metadata = Objects.requireNonNull(metadata, "Metadata cannot be null");
        this.state = StepState.CREATED;
    }

    public String getId() {
        return id;
    }

    public Step getStep() {
        return step;
    }

    public List<StepDepend> getDepends() {
        return Collections.unmodifiableList(depends);
    }

    public StepExecutionOptions getExecutionOptions() {
        return executionOptions;
    }

    public StepMetadata getMetadata() {
        return metadata;
    }

    public StepState getState() {
        return state;
    }

    public StepResult getResult() {
        return result;
    }

    public Exception getException() {
        return exception;
    }

    public boolean isTerminal() {
        return state != null && state.isTerminal();
    }

    public boolean isReadyToExecute() {
        return state != null && state.isReadyToExecute();
    }

    public StepEntry restore() {
        if (!isTerminal()) {
            this.state = StepState.RESTORED;
        }

        return this;
    }

    public StepEntry setState(StepState state) {
        this.state = Objects.requireNonNull(state, "State cannot be null");
        if (state.isReadyToExecute()) {
            this.result = null;
            this.exception = null;
        }

        return this;
    }

    public StepEntry setResult(StepResult result) {
        this.result = result;
        return this;
    }

    public StepEntry setException(Exception exception) {
        this.exception = exception;
        return this;
    }
}