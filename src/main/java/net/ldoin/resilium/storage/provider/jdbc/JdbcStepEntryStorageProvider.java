package net.ldoin.resilium.storage.provider.jdbc;

import net.ldoin.resilium.api.StepDepend;
import net.ldoin.resilium.api.StepEntry;
import net.ldoin.resilium.api.StepResult;
import net.ldoin.resilium.api.StepState;
import net.ldoin.resilium.api.StepMetadata;
import net.ldoin.resilium.api.WorkflowData;
import net.ldoin.resilium.storage.StepEntryStorageProvider;
import net.ldoin.resilium.storage.StoredStepEntry;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class JdbcStepEntryStorageProvider implements StepEntryStorageProvider {

    private final DataSource dataSource;

    public JdbcStepEntryStorageProvider(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "DataSource cannot be null");
        initializeSchema();
    }

    @Override
    public void create(String workflowId, List<StepEntry> steps) {
        replace(workflowId, steps);
    }

    @Override
    public void replace(String workflowId, List<StepEntry> steps) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            replace(connection, workflowId, steps);
            connection.commit();
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to replace stored steps for workflow '" + workflowId + "'", exception);
        }
    }

    @Override
    public void update(String workflowId, StepEntry stepEntry) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            update(connection, workflowId, stepEntry);
            connection.commit();
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to update stored step '" + stepEntry.getId() + "'", exception);
        }
    }

    @Override
    public List<StoredStepEntry> restore(String workflowId) {
        String stepSql = """
                SELECT step_id, state, result, exception_type, exception_message, attempt_count, created_at, started_at,
                       last_attempt_at, next_execution_at, updated_at, completed_at
                FROM workflow_steps
                WHERE workflow_id = ?
                ORDER BY step_id
                """;
        String dependsSql = """
                SELECT step_id, dependency_step_id, expected_state, expected_result
                FROM workflow_step_dependencies
                WHERE workflow_id = ?
                ORDER BY step_id, dependency_step_id
                """;
        try (Connection connection = dataSource.getConnection()) {
            Map<String, StoredStepEntryBuilder> builders = new HashMap<>();
            try (PreparedStatement statement = connection.prepareStatement(stepSql)) {
                statement.setString(1, workflowId);
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        builders.put(
                                resultSet.getString("step_id"),
                                new StoredStepEntryBuilder(
                                        resultSet.getString("step_id"),
                                        readEnum(resultSet.getString("state"), StepState.class),
                                        readEnum(resultSet.getString("result"), StepResult.class),
                                        resultSet.getString("exception_type"),
                                        resultSet.getString("exception_message"),
                                        readStepMetadata(resultSet)
                                )
                        );
                    }
                }
            }

            try (PreparedStatement statement = connection.prepareStatement(dependsSql)) {
                statement.setString(1, workflowId);
                try (ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        StoredStepEntryBuilder builder = builders.get(resultSet.getString("step_id"));
                        if (builder == null) {
                            continue;
                        }

                        builder.addDepend(new StepDepend(
                                resultSet.getString("dependency_step_id"),
                                readEnum(resultSet.getString("expected_state"), StepState.class),
                                readEnum(resultSet.getString("expected_result"), StepResult.class)
                        ));
                    }
                }
            }

            return builders.values().stream()
                    .map(StoredStepEntryBuilder::build)
                    .toList();
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to restore stored steps for workflow '" + workflowId + "'", exception);
        }
    }

    @Override
    public void delete(String workflowId) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            delete(connection, workflowId);
            connection.commit();
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to delete stored steps for workflow '" + workflowId + "'", exception);
        }
    }

    private void initializeSchema() {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.executeUpdate("""
                    CREATE TABLE IF NOT EXISTS workflow_steps (
                        workflow_id VARCHAR(255) NOT NULL,
                        step_id VARCHAR(255) NOT NULL,
                        state VARCHAR(64),
                        result VARCHAR(64),
                        exception_type VARCHAR(512),
                        exception_message VARCHAR(4000),
                        PRIMARY KEY (workflow_id, step_id)
                    )
                    """);
            addColumnIfMissing(connection, statement, "workflow_steps", "attempt_count", "ALTER TABLE workflow_steps ADD COLUMN attempt_count INT DEFAULT 0");
            addColumnIfMissing(connection, statement, "workflow_steps", "created_at", "ALTER TABLE workflow_steps ADD COLUMN created_at BIGINT");
            addColumnIfMissing(connection, statement, "workflow_steps", "started_at", "ALTER TABLE workflow_steps ADD COLUMN started_at BIGINT");
            addColumnIfMissing(connection, statement, "workflow_steps", "last_attempt_at", "ALTER TABLE workflow_steps ADD COLUMN last_attempt_at BIGINT");
            addColumnIfMissing(connection, statement, "workflow_steps", "next_execution_at", "ALTER TABLE workflow_steps ADD COLUMN next_execution_at BIGINT");
            addColumnIfMissing(connection, statement, "workflow_steps", "updated_at", "ALTER TABLE workflow_steps ADD COLUMN updated_at BIGINT");
            addColumnIfMissing(connection, statement, "workflow_steps", "completed_at", "ALTER TABLE workflow_steps ADD COLUMN completed_at BIGINT");
            statement.executeUpdate("""
                    CREATE TABLE IF NOT EXISTS workflow_step_dependencies (
                        workflow_id VARCHAR(255) NOT NULL,
                        step_id VARCHAR(255) NOT NULL,
                        dependency_step_id VARCHAR(255) NOT NULL,
                        expected_state VARCHAR(64),
                        expected_result VARCHAR(64),
                        PRIMARY KEY (workflow_id, step_id, dependency_step_id)
                    )
                    """);
            statement.executeUpdate("""
                    CREATE TABLE IF NOT EXISTS workflow_data (
                        workflow_id VARCHAR(255) NOT NULL,
                        data_key VARCHAR(255) NOT NULL,
                        data_value VARCHAR(4000),
                        PRIMARY KEY (workflow_id, data_key)
                    )
                    """);
            statement.executeUpdate("CREATE INDEX IF NOT EXISTS idx_workflow_steps_state ON workflow_steps(workflow_id, state)");
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to initialize step storage schema", exception);
        }
    }

    private void insertStep(Connection connection, String workflowId, StepEntry stepEntry) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                INSERT INTO workflow_steps(workflow_id, step_id, state, result, exception_type, exception_message, attempt_count,
                                           created_at, started_at, last_attempt_at, next_execution_at, updated_at, completed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """)) {
            statement.setString(1, workflowId);
            statement.setString(2, stepEntry.getId());
            statement.setString(3, writeEnum(stepEntry.getState()));
            statement.setString(4, writeEnum(stepEntry.getResult()));
            statement.setString(5, stepEntry.getException() == null ? null : stepEntry.getException().getClass().getName());
            statement.setString(6, stepEntry.getException() == null ? null : stepEntry.getException().getMessage());
            statement.setInt(7, stepEntry.getMetadata().getAttemptCount());
            setInstant(statement, 8, stepEntry.getMetadata().getCreatedAt());
            setInstant(statement, 9, stepEntry.getMetadata().getStartedAt());
            setInstant(statement, 10, stepEntry.getMetadata().getLastAttemptAt());
            setInstant(statement, 11, stepEntry.getMetadata().getNextExecutionAt());
            setInstant(statement, 12, stepEntry.getMetadata().getUpdatedAt());
            setInstant(statement, 13, stepEntry.getMetadata().getCompletedAt());
            statement.executeUpdate();
        }

        try (PreparedStatement statement = connection.prepareStatement("""
                INSERT INTO workflow_step_dependencies(workflow_id, step_id, dependency_step_id, expected_state, expected_result)
                VALUES (?, ?, ?, ?, ?)
                """)) {
            for (StepDepend depend : stepEntry.getDepends()) {
                statement.setString(1, workflowId);
                statement.setString(2, stepEntry.getId());
                statement.setString(3, depend.getId());
                statement.setString(4, writeEnum(depend.getState()));
                statement.setString(5, writeEnum(depend.getResult()));
                statement.addBatch();
            }

            statement.executeBatch();
        }
    }

    private void deleteStepRecords(Connection connection, String workflowId) throws SQLException {
        try (PreparedStatement depends = connection.prepareStatement("DELETE FROM workflow_step_dependencies WHERE workflow_id = ?");
             PreparedStatement steps = connection.prepareStatement("DELETE FROM workflow_steps WHERE workflow_id = ?")) {
            depends.setString(1, workflowId);
            depends.executeUpdate();
            steps.setString(1, workflowId);
            steps.executeUpdate();
        }
    }

    private void deleteSingleStepRecords(Connection connection, String workflowId, String stepId) throws SQLException {
        try (PreparedStatement depends = connection.prepareStatement("""
                DELETE FROM workflow_step_dependencies
                WHERE workflow_id = ? AND step_id = ?
                """);
             PreparedStatement steps = connection.prepareStatement("""
                DELETE FROM workflow_steps
                WHERE workflow_id = ? AND step_id = ?
                """)) {
            depends.setString(1, workflowId);
            depends.setString(2, stepId);
            depends.executeUpdate();
            steps.setString(1, workflowId);
            steps.setString(2, stepId);
            steps.executeUpdate();
        }
    }

    public void replaceData(String workflowId, WorkflowData data) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            replaceData(connection, workflowId, data);
            connection.commit();
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to replace workflow data for '" + workflowId + "'", exception);
        }
    }

    public WorkflowData restoreData(String workflowId) {
        String sql = """
                SELECT data_key, data_value
                FROM workflow_data
                WHERE workflow_id = ?
                ORDER BY data_key
                """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, workflowId);
            try (ResultSet resultSet = statement.executeQuery()) {
                WorkflowData workflowData = new WorkflowData();
                while (resultSet.next()) {
                    workflowData.put(resultSet.getString("data_key"), resultSet.getString("data_value"));
                }
                return workflowData;
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to restore workflow data for '" + workflowId + "'", exception);
        }
    }

    private <T extends Enum<T>> T readEnum(String value, Class<T> enumType) {
        return value == null ? null : Enum.valueOf(enumType, value);
    }

    private StepMetadata readStepMetadata(ResultSet resultSet) throws SQLException {
        return new StepMetadata()
                .setAttemptCount(resultSet.getInt("attempt_count"))
                .setCreatedAt(readInstant(resultSet, "created_at"))
                .setStartedAt(readInstant(resultSet, "started_at"))
                .setLastAttemptAt(readInstant(resultSet, "last_attempt_at"))
                .setNextExecutionAt(readInstant(resultSet, "next_execution_at"))
                .setUpdatedAt(readInstant(resultSet, "updated_at"))
                .setCompletedAt(readInstant(resultSet, "completed_at"));
    }

    private Instant readInstant(ResultSet resultSet, String column) throws SQLException {
        long value = resultSet.getLong(column);
        return resultSet.wasNull() ? null : Instant.ofEpochMilli(value);
    }

    private void setInstant(PreparedStatement statement, int index, Instant instant) throws SQLException {
        if (instant == null) {
            statement.setNull(index, Types.BIGINT);
        } else {
            statement.setLong(index, instant.toEpochMilli());
        }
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

    private void deleteDataRecords(Connection connection, String workflowId) throws SQLException {
        try (PreparedStatement data = connection.prepareStatement("DELETE FROM workflow_data WHERE workflow_id = ?")) {
            data.setString(1, workflowId);
            data.executeUpdate();
        }
    }

    private void insertData(Connection connection, String workflowId, WorkflowData data) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                INSERT INTO workflow_data(workflow_id, data_key, data_value)
                VALUES (?, ?, ?)
                """)) {
            for (Map.Entry<String, String> entry : data.asMap().entrySet()) {
                statement.setString(1, workflowId);
                statement.setString(2, entry.getKey());
                statement.setString(3, entry.getValue());
                statement.addBatch();
            }

            statement.executeBatch();
        }
    }

    private String writeEnum(Enum<?> value) {
        return value == null ? null : value.name();
    }

    void replace(Connection connection, String workflowId, List<StepEntry> steps) throws SQLException {
        deleteStepRecords(connection, workflowId);
        for (StepEntry step : steps) {
            insertStep(connection, workflowId, step);
        }
    }

    void update(Connection connection, String workflowId, StepEntry stepEntry) throws SQLException {
        deleteSingleStepRecords(connection, workflowId, stepEntry.getId());
        insertStep(connection, workflowId, stepEntry);
    }

    void replaceData(Connection connection, String workflowId, WorkflowData data) throws SQLException {
        deleteDataRecords(connection, workflowId);
        insertData(connection, workflowId, data);
    }

    void delete(Connection connection, String workflowId) throws SQLException {
        deleteStepRecords(connection, workflowId);
        deleteDataRecords(connection, workflowId);
    }

    private static class StoredStepEntryBuilder {

        private final String id;
        private final StepState state;
        private final StepResult result;
        private final String exceptionType;
        private final String exceptionMessage;
        private final StepMetadata metadata;
        private final List<StepDepend> depends = new ArrayList<>();

        private StoredStepEntryBuilder(String id, StepState state, StepResult result, String exceptionType, String exceptionMessage, StepMetadata metadata) {
            this.id = id;
            this.state = state;
            this.result = result;
            this.exceptionType = exceptionType;
            this.exceptionMessage = exceptionMessage;
            this.metadata = metadata;
        }

        private void addDepend(StepDepend depend) {
            depends.add(depend);
        }

        private StoredStepEntry build() {
            return new StoredStepEntry(
                    id,
                    state,
                    result,
                    exceptionType,
                    exceptionMessage,
                    depends,
                    metadata.getAttemptCount(),
                    metadata.getCreatedAt(),
                    metadata.getStartedAt(),
                    metadata.getLastAttemptAt(),
                    metadata.getNextExecutionAt(),
                    metadata.getUpdatedAt(),
                    metadata.getCompletedAt()
            );
        }
    }
}