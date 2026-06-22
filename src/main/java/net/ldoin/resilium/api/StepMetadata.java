package net.ldoin.resilium.api;

import java.time.Instant;

public class StepMetadata {

    private int attemptCount;
    private Instant createdAt;
    private Instant startedAt;
    private Instant lastAttemptAt;
    private Instant nextExecutionAt;
    private Instant updatedAt;
    private Instant completedAt;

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

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public Instant getNextExecutionAt() {
        return nextExecutionAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public StepMetadata setAttemptCount(int attemptCount) {
        this.attemptCount = attemptCount;
        return this;
    }

    public StepMetadata incrementAttemptCount() {
        this.attemptCount++;
        return this;
    }

    public StepMetadata setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
        return this;
    }

    public StepMetadata setStartedAt(Instant startedAt) {
        this.startedAt = startedAt;
        return this;
    }

    public StepMetadata setLastAttemptAt(Instant lastAttemptAt) {
        this.lastAttemptAt = lastAttemptAt;
        return this;
    }

    public StepMetadata setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
        return this;
    }

    public StepMetadata setNextExecutionAt(Instant nextExecutionAt) {
        this.nextExecutionAt = nextExecutionAt;
        return this;
    }

    public StepMetadata setCompletedAt(Instant completedAt) {
        this.completedAt = completedAt;
        return this;
    }
}