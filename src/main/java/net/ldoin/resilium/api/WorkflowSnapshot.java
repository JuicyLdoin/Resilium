package net.ldoin.resilium.api;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public class WorkflowSnapshot {

    private final String workflowId;
    private final String definitionId;
    private final Instant createdAt;
    private final Instant startedAt;
    private final Instant updatedAt;
    private final Instant completedAt;
    private final Instant cancellationRequestedAt;
    private final Instant nextExecutionAt;
    private final String claimedBy;
    private final Instant claimExpiresAt;
    private final long version;
    private final WorkflowState state;
    private final Map<String, String> data;
    private final List<StepSnapshot> steps;

    public WorkflowSnapshot(String workflowId, String definitionId, Instant createdAt, Instant startedAt, Instant updatedAt,
                            Instant completedAt, Instant cancellationRequestedAt, Instant nextExecutionAt, String claimedBy,
                            Instant claimExpiresAt, long version, WorkflowState state,
                            Map<String, String> data, List<StepSnapshot> steps) {
        this.workflowId = workflowId;
        this.definitionId = definitionId;
        this.createdAt = createdAt;
        this.startedAt = startedAt;
        this.updatedAt = updatedAt;
        this.completedAt = completedAt;
        this.cancellationRequestedAt = cancellationRequestedAt;
        this.nextExecutionAt = nextExecutionAt;
        this.claimedBy = claimedBy;
        this.claimExpiresAt = claimExpiresAt;
        this.version = version;
        this.state = state;
        this.data = Map.copyOf(data);
        this.steps = List.copyOf(steps);
    }

    public static WorkflowSnapshot from(Workflow workflow) {
        WorkflowMetadata metadata = workflow.getMetadata();
        return new WorkflowSnapshot(
                workflow.getId(),
                workflow.getDefinitionId(),
                metadata.getCreatedAt(),
                metadata.getStartedAt(),
                metadata.getUpdatedAt(),
                metadata.getCompletedAt(),
                metadata.getCancellationRequestedAt(),
                metadata.getNextExecutionAt(),
                metadata.getClaimedBy(),
                metadata.getClaimExpiresAt(),
                metadata.getVersion(),
                metadata.getState(),
                workflow.getData().asMap(),
                workflow.getSteps().stream().map(StepSnapshot::from).toList()
        );
    }

    public String getWorkflowId() {
        return workflowId;
    }

    public String getDefinitionId() {
        return definitionId;
    }

    public Map<String, String> getData() {
        return data;
    }

    public List<StepSnapshot> getSteps() {
        return steps;
    }

    public WorkflowState getState() {
        return state;
    }

    public Instant getNextExecutionAt() {
        return nextExecutionAt;
    }

    public String toJson() {
        StringBuilder builder = new StringBuilder();
        builder.append("{");
        appendField(builder, "workflowId", workflowId).append(",");
        appendField(builder, "definitionId", definitionId).append(",");
        appendField(builder, "createdAt", createdAt).append(",");
        appendField(builder, "startedAt", startedAt).append(",");
        appendField(builder, "updatedAt", updatedAt).append(",");
        appendField(builder, "completedAt", completedAt).append(",");
        appendField(builder, "cancellationRequestedAt", cancellationRequestedAt).append(",");
        appendField(builder, "nextExecutionAt", nextExecutionAt).append(",");
        appendField(builder, "claimedBy", claimedBy).append(",");
        appendField(builder, "claimExpiresAt", claimExpiresAt).append(",");
        appendField(builder, "state", state).append(",");
        builder.append("\"version\":").append(version).append(",");
        builder.append("\"data\":{");
        int dataIndex = 0;
        for (Map.Entry<String, String> entry : data.entrySet()) {
            if (dataIndex++ > 0) {
                builder.append(",");
            }

            appendJsonString(builder, entry.getKey());
            builder.append(":");
            if (entry.getValue() == null) {
                builder.append("null");
            } else {
                appendJsonString(builder, entry.getValue());
            }
        }

        builder.append("},");
        builder.append("\"steps\":[");
        for (int i = 0; i < steps.size(); i++) {
            StepSnapshot step = steps.get(i);
            if (i > 0) {
                builder.append(",");
            }

            builder.append("{");
            appendField(builder, "id", step.getId()).append(",");
            appendField(builder, "state", step.getState()).append(",");
            appendField(builder, "result", step.getResult()).append(",");
            builder.append("\"attemptCount\":").append(step.getAttemptCount()).append(",");
            appendField(builder, "createdAt", step.getCreatedAt()).append(",");
            appendField(builder, "startedAt", step.getStartedAt()).append(",");
            appendField(builder, "lastAttemptAt", step.getLastAttemptAt()).append(",");
            appendField(builder, "nextExecutionAt", step.getNextExecutionAt()).append(",");
            appendField(builder, "updatedAt", step.getUpdatedAt()).append(",");
            appendField(builder, "completedAt", step.getCompletedAt()).append(",");
            appendField(builder, "exceptionMessage", step.getExceptionMessage()).append(",");
            builder.append("\"dependencies\":[");
            for (int dependencyIndex = 0; dependencyIndex < step.getDependencies().size(); dependencyIndex++) {
                if (dependencyIndex > 0) {
                    builder.append(",");
                }

                appendJsonString(builder, step.getDependencies().get(dependencyIndex));
            }

            builder.append("]}");
        }

        builder.append("]}");
        return builder.toString();
    }

    private StringBuilder appendField(StringBuilder builder, String field, Object value) {
        builder.append("\"").append(field).append("\":");
        if (value == null) {
            builder.append("null");
        } else {
            appendJsonString(builder, String.valueOf(value));
        }

        return builder;
    }

    private void appendJsonString(StringBuilder builder, String value) {
        builder.append("\"")
                .append(value.replace("\\", "\\\\").replace("\"", "\\\""))
                .append("\"");
    }
}