package net.ldoin.resilium.api;

import java.util.Objects;

public class WorkflowExecutionOptions {

    private WorkflowFailureStrategy onError;
    private WorkflowFailureStrategy onInterrupted;
    private int maxParallelism;

    public WorkflowExecutionOptions() {
        this(WorkflowFailureStrategy.CONTINUE, WorkflowFailureStrategy.CONTINUE, 1);
    }

    public WorkflowExecutionOptions(WorkflowFailureStrategy onError, WorkflowFailureStrategy onInterrupted) {
        this(onError, onInterrupted, 1);
    }

    public WorkflowExecutionOptions(WorkflowFailureStrategy onError, WorkflowFailureStrategy onInterrupted, int maxParallelism) {
        this.onError = Objects.requireNonNull(onError, "Error strategy cannot be null");
        this.onInterrupted = Objects.requireNonNull(onInterrupted, "Interrupted strategy cannot be null");
        setMaxParallelism(maxParallelism);
    }

    public WorkflowFailureStrategy getOnError() {
        return onError;
    }

    public WorkflowFailureStrategy getOnInterrupted() {
        return onInterrupted;
    }

    public int getMaxParallelism() {
        return maxParallelism;
    }

    public WorkflowExecutionOptions setOnError(WorkflowFailureStrategy onError) {
        this.onError = Objects.requireNonNull(onError, "Error strategy cannot be null");
        return this;
    }

    public WorkflowExecutionOptions setOnInterrupted(WorkflowFailureStrategy onInterrupted) {
        this.onInterrupted = Objects.requireNonNull(onInterrupted, "Interrupted strategy cannot be null");
        return this;
    }

    public WorkflowExecutionOptions setMaxParallelism(int maxParallelism) {
        if (maxParallelism < 1) {
            throw new IllegalArgumentException("maxParallelism must be greater than 0");
        }

        this.maxParallelism = maxParallelism;
        return this;
    }
}