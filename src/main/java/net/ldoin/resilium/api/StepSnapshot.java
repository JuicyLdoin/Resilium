package net.ldoin.resilium.api;

import java.time.Instant;
import java.util.List;

public class StepSnapshot {

    private final String id;
    private final StepState state;
    private final StepResult result;
    private final int attemptCount;
    private final Instant createdAt;
    private final Instant startedAt;
    private final Instant lastAttemptAt;
    private final Instant nextExecutionAt;
    private final Instant updatedAt;
    private final Instant completedAt;
    private final List<String> dependencies;
    private final String exceptionMessage;

    public StepSnapshot(String id, StepState state, StepResult result, int attemptCount, Instant createdAt, Instant startedAt,
                        Instant lastAttemptAt, Instant nextExecutionAt, Instant updatedAt, Instant completedAt,
                        List<String> dependencies, String exceptionMessage) {
        this.id = id;
        this.state = state;
        this.result = result;
        this.attemptCount = attemptCount;
        this.createdAt = createdAt;
        this.startedAt = startedAt;
        this.lastAttemptAt = lastAttemptAt;
        this.nextExecutionAt = nextExecutionAt;
        this.updatedAt = updatedAt;
        this.completedAt = completedAt;
        this.dependencies = List.copyOf(dependencies);
        this.exceptionMessage = exceptionMessage;
    }

    public static StepSnapshot from(StepEntry stepEntry) {
        StepMetadata metadata = stepEntry.getMetadata();
        return new StepSnapshot(
                stepEntry.getId(),
                stepEntry.getState(),
                stepEntry.getResult(),
                metadata.getAttemptCount(),
                metadata.getCreatedAt(),
                metadata.getStartedAt(),
                metadata.getLastAttemptAt(),
                metadata.getNextExecutionAt(),
                metadata.getUpdatedAt(),
                metadata.getCompletedAt(),
                stepEntry.getDepends().stream().map(StepDepend::getId).toList(),
                stepEntry.getException() == null ? null : stepEntry.getException().getMessage()
        );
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

    public List<String> getDependencies() {
        return dependencies;
    }

    public String getExceptionMessage() {
        return exceptionMessage;
    }
}