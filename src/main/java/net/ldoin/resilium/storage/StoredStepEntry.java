package net.ldoin.resilium.storage;

import net.ldoin.resilium.api.StepDepend;
import net.ldoin.resilium.api.StepResult;
import net.ldoin.resilium.api.StepState;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

public class StoredStepEntry {

    private final String id;
    private final StepState state;
    private final StepResult result;
    private final String exceptionType;
    private final String exceptionMessage;
    private final List<StepDepend> depends;
    private final int attemptCount;
    private final Instant createdAt;
    private final Instant startedAt;
    private final Instant lastAttemptAt;
    private final Instant nextExecutionAt;
    private final Instant updatedAt;
    private final Instant completedAt;

    public StoredStepEntry(String id, StepState state, StepResult result, String exceptionType, String exceptionMessage, List<StepDepend> depends,
                           int attemptCount, Instant createdAt, Instant startedAt, Instant lastAttemptAt, Instant nextExecutionAt,
                           Instant updatedAt, Instant completedAt) {
        this.id = Objects.requireNonNull(id, "Step id cannot be null");
        this.state = state;
        this.result = result;
        this.exceptionType = exceptionType;
        this.exceptionMessage = exceptionMessage;
        this.depends = List.copyOf(Objects.requireNonNull(depends, "Depends cannot be null"));
        this.attemptCount = attemptCount;
        this.createdAt = createdAt;
        this.startedAt = startedAt;
        this.lastAttemptAt = lastAttemptAt;
        this.nextExecutionAt = nextExecutionAt;
        this.updatedAt = updatedAt;
        this.completedAt = completedAt;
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

    public String getExceptionType() {
        return exceptionType;
    }

    public String getExceptionMessage() {
        return exceptionMessage;
    }

    public List<StepDepend> getDepends() {
        return depends;
    }

    public int getAttemptCount() {
        return attemptCount;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getLastAttemptAt() {
        return lastAttemptAt;
    }

    public Instant getNextExecutionAt() {
        return nextExecutionAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }
}