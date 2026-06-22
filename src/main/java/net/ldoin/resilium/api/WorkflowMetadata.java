package net.ldoin.resilium.api;

import java.time.Instant;

public class WorkflowMetadata {

    private Instant createdAt;
    private Instant startedAt;
    private Instant updatedAt;
    private Instant completedAt;
    private Instant cancellationRequestedAt;
    private Instant nextExecutionAt;
    private String claimedBy;
    private Instant claimExpiresAt;
    private WorkflowState state = WorkflowState.CREATED;
    private long version;

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public Instant getCancellationRequestedAt() {
        return cancellationRequestedAt;
    }

    public Instant getNextExecutionAt() {
        return nextExecutionAt;
    }

    public String getClaimedBy() {
        return claimedBy;
    }

    public Instant getClaimExpiresAt() {
        return claimExpiresAt;
    }

    public long getVersion() {
        return version;
    }

    public WorkflowState getState() {
        return state;
    }

    public WorkflowMetadata setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
        return this;
    }

    public WorkflowMetadata setStartedAt(Instant startedAt) {
        this.startedAt = startedAt;
        return this;
    }

    public WorkflowMetadata setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
        return this;
    }

    public WorkflowMetadata setCompletedAt(Instant completedAt) {
        this.completedAt = completedAt;
        return this;
    }

    public WorkflowMetadata setCancellationRequestedAt(Instant cancellationRequestedAt) {
        this.cancellationRequestedAt = cancellationRequestedAt;
        return this;
    }

    public WorkflowMetadata setNextExecutionAt(Instant nextExecutionAt) {
        this.nextExecutionAt = nextExecutionAt;
        return this;
    }

    public WorkflowMetadata setClaimedBy(String claimedBy) {
        this.claimedBy = claimedBy;
        return this;
    }

    public WorkflowMetadata setClaimExpiresAt(Instant claimExpiresAt) {
        this.claimExpiresAt = claimExpiresAt;
        return this;
    }

    public WorkflowMetadata setState(WorkflowState state) {
        this.state = state;
        return this;
    }

    public WorkflowMetadata setVersion(long version) {
        this.version = version;
        return this;
    }

    public WorkflowMetadata incrementVersion() {
        this.version++;
        return this;
    }
}