package net.ldoin.resilium.storage.provider.jdbc;

import net.ldoin.resilium.api.StepEntry;
import net.ldoin.resilium.api.Workflow;
import net.ldoin.resilium.api.WorkflowMetadata;
import net.ldoin.resilium.api.WorkflowState;
import net.ldoin.resilium.storage.StepEntryStorageProvider;
import net.ldoin.resilium.storage.WorkflowDefinitionResolver;
import net.ldoin.resilium.storage.WorkflowStorageProvider;
import net.ldoin.resilium.storage.exception.WorkflowOptimisticLockException;
import net.ldoin.resilium.storage.exception.WorkflowAlreadyExistsException;
import net.ldoin.resilium.storage.support.WorkflowStorageSupport;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

public class JdbcWorkflowStorageProvider implements WorkflowStorageProvider {

    private static final System.Logger LOGGER = System.getLogger(JdbcWorkflowStorageProvider.class.getName());

    private final DataSource dataSource;
    private final JdbcStepEntryStorageProvider stepEntryStorageProvider;

    public JdbcWorkflowStorageProvider(DataSource dataSource) {
        this(dataSource, new JdbcStepEntryStorageProvider(dataSource));
    }

    public JdbcWorkflowStorageProvider(DataSource dataSource, JdbcStepEntryStorageProvider stepEntryStorageProvider) {
        this.dataSource = Objects.requireNonNull(dataSource, "DataSource cannot be null");
        this.stepEntryStorageProvider = Objects.requireNonNull(stepEntryStorageProvider, "Step storage provider cannot be null");
        initializeSchema();
    }

    @Override
    public void create(Workflow workflow) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                workflow.getMetadata().setVersion(0);
                insertWorkflow(connection, workflow);
                stepEntryStorageProvider.replace(connection, workflow.getId(), workflow.getSteps());
                stepEntryStorageProvider.replaceData(connection, workflow.getId(), workflow.getData());
                connection.commit();
            } catch (SQLException | RuntimeException exception) {
                rollback(connection);
                throw exception;
            }
        } catch (SQLException exception) {
            if (isConstraintViolation(exception)) {
                throw new WorkflowAlreadyExistsException("Workflow already exists: " + workflow.getId(), exception);
            }
            throw new IllegalStateException("Failed to create workflow '" + workflow.getId() + "'", exception);
        }
    }

    @Override
    public List<Workflow> restoreUncompleted() {
        throw new UnsupportedOperationException("JDBC workflow restore requires a definition resolver");
    }

    @Override
    public List<Workflow> restoreUncompleted(WorkflowDefinitionResolver resolver) {
        List<Workflow> restored = new ArrayList<>();
        for (StoredWorkflowRecord record : findUncompletedWorkflows()) {
            Workflow definition = resolver.resolve(record.definitionId());
            if (definition == null) {
                continue;
            }

            Workflow restoredWorkflow = WorkflowStorageSupport.mergeStoredState(record.workflowId(), definition, stepEntryStorageProvider.restore(record.workflowId()));
            WorkflowStorageSupport.applyWorkflowMetadata(restoredWorkflow, record.metadata());
            WorkflowStorageSupport.applyWorkflowData(restoredWorkflow, stepEntryStorageProvider.restoreData(record.workflowId()));
            restored.add(restoredWorkflow);
        }

        return restored;
    }

    @Override
    public List<Workflow> claimUncompleted(WorkflowDefinitionResolver resolver, String ownerId, long leaseMillis) {
        return claimDueUncompleted(resolver, ownerId, leaseMillis, Instant.now(), Integer.MAX_VALUE);
    }

    @Override
    public List<Workflow> claimDueUncompleted(WorkflowDefinitionResolver resolver, String ownerId, long leaseMillis,
                                              Instant now, int limit) {
        List<Workflow> claimed = new ArrayList<>();
        for (StoredWorkflowRecord record : findClaimableUncompletedWorkflows(ownerId, now)) {
            if (claimed.size() >= limit) {
                break;
            }

            if (!claim(record.workflowId(), ownerId, leaseMillis)) {
                continue;
            }

            StoredWorkflowRecord claimedRecord = findWorkflowRecord(record.workflowId());
            if (claimedRecord == null) {
                continue;
            }

            Workflow definition = resolver.resolve(claimedRecord.definitionId());
            if (definition == null) {
                releaseClaim(record.workflowId(), ownerId);
                continue;
            }

            Workflow restored = WorkflowStorageSupport.mergeStoredState(
                    claimedRecord.workflowId(),
                    definition,
                    stepEntryStorageProvider.restore(claimedRecord.workflowId())
            );
            WorkflowStorageSupport.applyWorkflowMetadata(restored, claimedRecord.metadata());
            WorkflowStorageSupport.applyWorkflowData(restored, stepEntryStorageProvider.restoreData(claimedRecord.workflowId()));
            claimed.add(restored);
        }

        return claimed;
    }

    @Override
    public boolean claim(String workflowId, String ownerId, long leaseMillis) {
        String sql = """
                UPDATE workflows
                SET claimed_by = ?, claim_expires_at = ?, updated_at = ?, version = version + 1
                WHERE workflow_id = ?
                  AND (claimed_by IS NULL OR claim_expires_at IS NULL OR claim_expires_at < ?)
                """;

        Instant now = Instant.now();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, ownerId);
            setInstant(statement, 2, now.plusMillis(leaseMillis));
            setInstant(statement, 3, now);
            statement.setString(4, workflowId);
            setInstant(statement, 5, now);
            return statement.executeUpdate() > 0;
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to claim workflow '" + workflowId + "'", exception);
        }
    }

    @Override
    public boolean renewClaim(String workflowId, String ownerId, long leaseMillis) {
        String sql = """
                UPDATE workflows
                SET claim_expires_at = ?, updated_at = ?, version = version + 1
                WHERE workflow_id = ? AND claimed_by = ?
                """;

        Instant now = Instant.now();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            setInstant(statement, 1, now.plusMillis(leaseMillis));
            setInstant(statement, 2, now);
            statement.setString(3, workflowId);
            statement.setString(4, ownerId);
            return statement.executeUpdate() > 0;
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to renew workflow claim '" + workflowId + "'", exception);
        }
    }

    @Override
    public void releaseClaim(String workflowId, String ownerId) {
        String sql = """
                UPDATE workflows
                SET claimed_by = NULL, claim_expires_at = NULL, updated_at = ?, version = version + 1
                WHERE workflow_id = ? AND claimed_by = ?
                """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            setInstant(statement, 1, Instant.now());
            statement.setString(2, workflowId);
            statement.setString(3, ownerId);
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to release workflow claim '" + workflowId + "'", exception);
        }
    }

    @Override
    public Optional<Workflow> find(String workflowId, WorkflowDefinitionResolver resolver) {
        StoredWorkflowRecord record = findWorkflowRecord(workflowId);
        if (record == null) {
            return Optional.empty();
        }

        Workflow definition = resolver.resolve(record.definitionId());
        if (definition == null) {
            return Optional.empty();
        }

        Workflow restored = WorkflowStorageSupport.mergeStoredState(record.workflowId(), definition, stepEntryStorageProvider.restore(record.workflowId()));
        WorkflowStorageSupport.applyWorkflowMetadata(restored, record.metadata());
        WorkflowStorageSupport.applyWorkflowData(restored, stepEntryStorageProvider.restoreData(record.workflowId()));
        return Optional.of(restored);
    }

    @Override
    public void update(Workflow workflow) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                updateWorkflow(connection, workflow);
                stepEntryStorageProvider.replace(connection, workflow.getId(), workflow.getSteps());
                stepEntryStorageProvider.replaceData(connection, workflow.getId(), workflow.getData());
                connection.commit();
            } catch (SQLException | RuntimeException exception) {
                rollback(connection);
                throw exception;
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to update workflow '" + workflow.getId() + "'", exception);
        }
    }

    @Override
    public void update(Workflow workflow, StepEntry stepEntry) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                updateWorkflow(connection, workflow);
                stepEntryStorageProvider.update(connection, workflow.getId(), stepEntry);
                stepEntryStorageProvider.replaceData(connection, workflow.getId(), workflow.getData());
                connection.commit();
            } catch (SQLException | RuntimeException exception) {
                rollback(connection);
                throw exception;
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to update step '" + stepEntry.getId() + "'", exception);
        }
    }

    @Override
    public void delete(Workflow workflow) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (PreparedStatement statement = connection.prepareStatement("DELETE FROM workflows WHERE workflow_id = ?")) {
                stepEntryStorageProvider.delete(connection, workflow.getId());
                statement.setString(1, workflow.getId());
                statement.executeUpdate();
                connection.commit();
            } catch (SQLException | RuntimeException exception) {
                rollback(connection);
                throw exception;
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to delete workflow '" + workflow.getId() + "'", exception);
        }
    }

    @Override
    public StepEntryStorageProvider getStepEntryStorageProvider() {
        return stepEntryStorageProvider;
    }

    private void initializeSchema() {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.executeUpdate("""
                    CREATE TABLE IF NOT EXISTS workflows (
                        workflow_id VARCHAR(255) PRIMARY KEY,
                        definition_id VARCHAR(255) NOT NULL,
                        version BIGINT NOT NULL,
                        created_at BIGINT,
                        started_at BIGINT,
                        updated_at BIGINT NOT NULL,
                        completed_at BIGINT,
                        cancellation_requested_at BIGINT,
                        next_execution_at BIGINT,
                        workflow_state VARCHAR(64),
                        claimed_by VARCHAR(255),
                        claim_expires_at BIGINT
                    )
                    """);
            addColumnIfMissing(connection, statement, "workflows", "created_at", "ALTER TABLE workflows ADD COLUMN created_at BIGINT");
            addColumnIfMissing(connection, statement, "workflows", "started_at", "ALTER TABLE workflows ADD COLUMN started_at BIGINT");
            addColumnIfMissing(connection, statement, "workflows", "completed_at", "ALTER TABLE workflows ADD COLUMN completed_at BIGINT");
            addColumnIfMissing(connection, statement, "workflows", "cancellation_requested_at", "ALTER TABLE workflows ADD COLUMN cancellation_requested_at BIGINT");
            addColumnIfMissing(connection, statement, "workflows", "next_execution_at", "ALTER TABLE workflows ADD COLUMN next_execution_at BIGINT");
            addColumnIfMissing(connection, statement, "workflows", "workflow_state", "ALTER TABLE workflows ADD COLUMN workflow_state VARCHAR(64)");
            addColumnIfMissing(connection, statement, "workflows", "definition_id", "ALTER TABLE workflows ADD COLUMN definition_id VARCHAR(255) DEFAULT ''");
            addColumnIfMissing(connection, statement, "workflows", "version", "ALTER TABLE workflows ADD COLUMN version BIGINT DEFAULT 0");
            addColumnIfMissing(connection, statement, "workflows", "claimed_by", "ALTER TABLE workflows ADD COLUMN claimed_by VARCHAR(255)");
            addColumnIfMissing(connection, statement, "workflows", "claim_expires_at", "ALTER TABLE workflows ADD COLUMN claim_expires_at BIGINT");
            statement.executeUpdate("CREATE INDEX IF NOT EXISTS idx_workflows_due ON workflows(next_execution_at, claim_expires_at)");
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to initialize workflow storage schema", exception);
        }
    }

    private List<StoredWorkflowRecord> findUncompletedWorkflows() {
        String sql = """
                SELECT DISTINCT wf.workflow_id, wf.definition_id, wf.version, wf.created_at, wf.started_at, wf.updated_at,
                                wf.completed_at, wf.cancellation_requested_at, wf.next_execution_at, wf.workflow_state,
                                wf.claimed_by, wf.claim_expires_at
                FROM workflows wf
                JOIN workflow_steps ws ON ws.workflow_id = wf.workflow_id
                WHERE ws.state IS NULL OR ws.state NOT IN ('COMPLETED', 'FAILED', 'INTERRUPTED', 'SKIPPED')
                ORDER BY wf.workflow_id
                """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql);
             ResultSet resultSet = statement.executeQuery()) {
            List<StoredWorkflowRecord> records = new ArrayList<>();
            while (resultSet.next()) {
                records.add(buildStoredWorkflowRecord(resultSet));
            }

            return records;
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to query uncompleted workflows", exception);
        }
    }

    private List<StoredWorkflowRecord> findClaimableUncompletedWorkflows(String ownerId, Instant now) {
        String sql = """
                SELECT DISTINCT wf.workflow_id, wf.definition_id, wf.version, wf.created_at, wf.started_at, wf.updated_at,
                                wf.completed_at, wf.cancellation_requested_at, wf.next_execution_at, wf.workflow_state,
                                wf.claimed_by, wf.claim_expires_at
                FROM workflows wf
                JOIN workflow_steps ws ON ws.workflow_id = wf.workflow_id
                WHERE (ws.state IS NULL OR ws.state NOT IN ('COMPLETED', 'FAILED', 'INTERRUPTED', 'SKIPPED'))
                  AND (wf.next_execution_at IS NULL OR wf.next_execution_at <= ?)
                  AND (wf.claimed_by IS NULL OR wf.claim_expires_at IS NULL OR wf.claim_expires_at < ?)
                ORDER BY wf.workflow_id
                """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            setInstant(statement, 1, now);
            setInstant(statement, 2, now);
            try (ResultSet resultSet = statement.executeQuery()) {
                List<StoredWorkflowRecord> records = new ArrayList<>();
                while (resultSet.next()) {
                    records.add(buildStoredWorkflowRecord(resultSet));
                }

                return records;
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to query claimable workflows", exception);
        }
    }

    private void insertWorkflow(Connection connection, Workflow workflow) throws SQLException {
        try (PreparedStatement insert = connection.prepareStatement("""
                INSERT INTO workflows(workflow_id, definition_id, version, created_at, started_at, updated_at, completed_at,
                                      cancellation_requested_at, next_execution_at, workflow_state, claimed_by, claim_expires_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """)) {
            insert.setString(1, workflow.getId());
            insert.setString(2, workflow.getDefinitionId());
            insert.setLong(3, workflow.getMetadata().getVersion());
            setInstant(insert, 4, workflow.getMetadata().getCreatedAt());
            setInstant(insert, 5, workflow.getMetadata().getStartedAt());
            setInstant(insert, 6, workflow.getMetadata().getUpdatedAt() == null ? Instant.now() : workflow.getMetadata().getUpdatedAt());
            setInstant(insert, 7, workflow.getMetadata().getCompletedAt());
            setInstant(insert, 8, workflow.getMetadata().getCancellationRequestedAt());
            setInstant(insert, 9, workflow.getMetadata().getNextExecutionAt());
            insert.setString(10, writeEnum(workflow.getMetadata().getState()));
            insert.setString(11, workflow.getMetadata().getClaimedBy());
            setInstant(insert, 12, workflow.getMetadata().getClaimExpiresAt());
            insert.executeUpdate();
        }
    }

    private void updateWorkflow(Connection connection, Workflow workflow) throws SQLException {
        long expectedVersion = workflow.getMetadata().getVersion();
        String sql = """
                UPDATE workflows
                SET definition_id = ?, version = ?, created_at = ?, started_at = ?, updated_at = ?, completed_at = ?,
                    cancellation_requested_at = ?, next_execution_at = ?, workflow_state = ?, claimed_by = ?, claim_expires_at = ?
                WHERE workflow_id = ? AND version = ?
                """;
        long nextVersion = expectedVersion + 1;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, workflow.getDefinitionId());
            statement.setLong(2, nextVersion);
            setInstant(statement, 3, workflow.getMetadata().getCreatedAt());
            setInstant(statement, 4, workflow.getMetadata().getStartedAt());
            setInstant(statement, 5, workflow.getMetadata().getUpdatedAt() == null ? Instant.now() : workflow.getMetadata().getUpdatedAt());
            setInstant(statement, 6, workflow.getMetadata().getCompletedAt());
            setInstant(statement, 7, workflow.getMetadata().getCancellationRequestedAt());
            setInstant(statement, 8, workflow.getMetadata().getNextExecutionAt());
            statement.setString(9, writeEnum(workflow.getMetadata().getState()));
            statement.setString(10, workflow.getMetadata().getClaimedBy());
            setInstant(statement, 11, workflow.getMetadata().getClaimExpiresAt());
            statement.setString(12, workflow.getId());
            statement.setLong(13, expectedVersion);
            if (statement.executeUpdate() == 0) {
                throw new WorkflowOptimisticLockException("Workflow '" + workflow.getId() + "' update conflict at version " + expectedVersion);
            }

            workflow.getMetadata().setVersion(nextVersion);
        }
    }

    private StoredWorkflowRecord findWorkflowRecord(String workflowId) {
        String sql = """
                SELECT workflow_id, definition_id, version, created_at, started_at, updated_at, completed_at,
                       cancellation_requested_at, next_execution_at, workflow_state, claimed_by, claim_expires_at
                FROM workflows
                WHERE workflow_id = ?
                """;

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, workflowId);
            try (ResultSet resultSet = statement.executeQuery()) {
                if (!resultSet.next()) {
                    return null;
                }

                return buildStoredWorkflowRecord(resultSet);
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to query workflow '" + workflowId + "'", exception);
        }
    }

    private StoredWorkflowRecord buildStoredWorkflowRecord(ResultSet resultSet) throws SQLException {
        return new StoredWorkflowRecord(
                resultSet.getString("workflow_id"),
                normalizeDefinitionId(resultSet.getString("definition_id"), resultSet.getString("workflow_id")),
                new WorkflowMetadata()
                        .setVersion(resultSet.getLong("version"))
                        .setCreatedAt(readInstant(resultSet.getLong("created_at"), resultSet.wasNull()))
                        .setStartedAt(readInstant(resultSet.getLong("started_at"), resultSet.wasNull()))
                        .setUpdatedAt(readInstant(resultSet.getLong("updated_at"), resultSet.wasNull()))
                        .setCompletedAt(readInstant(resultSet.getLong("completed_at"), resultSet.wasNull()))
                        .setCancellationRequestedAt(readInstant(resultSet.getLong("cancellation_requested_at"), resultSet.wasNull()))
                        .setNextExecutionAt(readInstant(resultSet.getLong("next_execution_at"), resultSet.wasNull()))
                        .setState(readEnum(resultSet.getString("workflow_state"), WorkflowState.class, WorkflowState.CREATED))
                        .setClaimedBy(resultSet.getString("claimed_by"))
                        .setClaimExpiresAt(readInstant(resultSet.getLong("claim_expires_at"), resultSet.wasNull()))
        );
    }

    private void addColumnIfMissing(Connection connection, Statement statement, String tableName, String columnName, String sql) throws SQLException {
        if (hasColumn(connection, tableName, columnName)) {
            return;
        }

        statement.executeUpdate(sql);
    }

    private boolean hasColumn(Connection connection, String tableName, String columnName) throws SQLException {
        try (ResultSet columns = connection.getMetaData().getColumns(null, null, tableName, columnName)) {
            if (columns.next()) {
                return true;
            }
        }

        try (ResultSet columns = connection.getMetaData().getColumns(null, null, tableName.toUpperCase(), columnName.toUpperCase())) {
            return columns.next();
        }
    }

    private void setInstant(PreparedStatement statement, int index, Instant instant) throws SQLException {
        if (instant == null) {
            statement.setNull(index, Types.BIGINT);
        } else {
            statement.setLong(index, instant.toEpochMilli());
        }
    }

    private Instant readInstant(long value, boolean wasNull) {
        return wasNull ? null : Instant.ofEpochMilli(value);
    }

    private String normalizeDefinitionId(String definitionId, String workflowId) {
        return definitionId == null || definitionId.isBlank() ? workflowId : definitionId;
    }

    private String writeEnum(Enum<?> value) {
        return value == null ? null : value.name();
    }

    private <T extends Enum<T>> T readEnum(String value, Class<T> enumType, T defaultValue) {
        return value == null || value.isBlank() ? defaultValue : Enum.valueOf(enumType, value);
    }

    private void rollback(Connection connection) {
        try {
            connection.rollback();
        } catch (SQLException rollbackException) {
            LOGGER.log(System.Logger.Level.WARNING, "Failed to roll back JDBC workflow transaction", rollbackException);
        }
    }

    private boolean isConstraintViolation(SQLException exception) {
        String sqlState = exception.getSQLState();
        return (sqlState != null && sqlState.startsWith("23")) || exception.getErrorCode() == 19;
    }

    private record StoredWorkflowRecord(String workflowId, String definitionId, WorkflowMetadata metadata) {
    }
}