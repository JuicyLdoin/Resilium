package net.ldoin.resilium.api;

import java.util.Objects;

public class StepDepend {

    private final String id;
    private StepState state;
    private StepResult result;
    private boolean passed;

    public StepDepend(String id) {
        this(id, StepState.COMPLETED, StepResult.SUCCESS);
    }

    public StepDepend(String id, StepState state) {
        this(id, state, null);
    }

    public StepDepend(String id, StepResult result) {
        this(id, null, result);
    }

    public StepDepend(String id, StepState state, StepResult result) {
        Objects.requireNonNull(id, "ID cannot be null");

        this.id = id;
        this.state = state;
        this.result = result;
    }

    public String getId() {
        return id;
    }

    public StepState getState() {
        return state;
    }

    public StepResult getResult() {
        return result;
    }

    public boolean isPassed() {
        return passed;
    }

    public StepDepend setState(StepState state) {
        this.state = state;
        return this;
    }

    public StepDepend setResult(StepResult result) {
        this.result = result;
        return this;
    }

    public StepDepend setPassed(boolean passed) {
        this.passed = passed;
        return this;
    }
}