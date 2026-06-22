package net.ldoin.resilium;

import net.ldoin.resilium.api.StepResult;
import net.ldoin.resilium.api.StepState;
import net.ldoin.resilium.api.Workflow;
import net.ldoin.resilium.api.WorkflowData;
import net.ldoin.resilium.api.WorkflowBuilder;
import net.ldoin.resilium.api.WorkflowState;
import net.ldoin.resilium.storage.WorkflowStorage;
import net.ldoin.resilium.storage.exception.WorkflowOptimisticLockException;
import net.ldoin.resilium.storage.provider.H2StorageProvider;
import net.ldoin.resilium.storage.provider.SqliteStorageProvider;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Comparator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SqlStorageProviderTest {

    @Test
    void shouldRestorePersistedStepStateFromH2() {
        WorkflowStorage storage = new WorkflowStorage(new H2StorageProvider("jdbc:h2:mem:resilium-test;DB_CLOSE_DELAY=-1"));
        Workflow persisted = WorkflowBuilder.builder("sql-restore")
                .step("first", context -> StepResult.SUCCESS)
                .next()
                .step("second", context -> StepResult.SUCCESS)
                .depend("first")
                .build()
                .next()
                .build();

        persisted.findStep("first").orElseThrow()
                .setState(StepState.COMPLETED)
                .setResult(StepResult.SUCCESS);
        persisted.findStep("first").orElseThrow().getMetadata()
                .setAttemptCount(2)
                .setCreatedAt(Instant.parse("2026-01-01T00:00:00Z"))
                .setStartedAt(Instant.parse("2026-01-01T00:00:05Z"))
                .setLastAttemptAt(Instant.parse("2026-01-01T00:00:10Z"))
                .setUpdatedAt(Instant.parse("2026-01-01T00:00:15Z"))
                .setCompletedAt(Instant.parse("2026-01-01T00:00:20Z"));
        persisted.findStep("second").orElseThrow()
                .setState(StepState.RUNNING);
        persisted.findStep("second").orElseThrow().getMetadata()
                .setAttemptCount(1)
                .setCreatedAt(Instant.parse("2026-01-01T00:01:00Z"))
                .setStartedAt(Instant.parse("2026-01-01T00:01:05Z"))
                .setLastAttemptAt(Instant.parse("2026-01-01T00:01:10Z"))
                .setUpdatedAt(Instant.parse("2026-01-01T00:01:15Z"));
        persisted.getMetadata()
                .setCreatedAt(Instant.parse("2026-01-01T00:00:00Z"))
                .setStartedAt(Instant.parse("2026-01-01T00:00:05Z"))
                .setUpdatedAt(Instant.parse("2026-01-01T00:01:15Z"));
        persisted.getData().put("chat_id", "42");

        storage.create(persisted);
        storage.update(persisted, persisted.findStep("first").orElseThrow());
        storage.update(persisted, persisted.findStep("second").orElseThrow());

        Workflow restored = storage.restoreUncompleted(workflowId -> WorkflowBuilder.builder(workflowId)
                        .step("first", context -> StepResult.SUCCESS)
                        .next()
                        .step("second", context -> StepResult.SUCCESS)
                        .depend("first")
                        .build()
                        .next()
                        .build())
                .get(0);

        assertEquals(StepState.COMPLETED, restored.findStep("first").orElseThrow().getState());
        assertEquals(StepResult.SUCCESS, restored.findStep("first").orElseThrow().getResult());
        assertEquals(2, restored.findStep("first").orElseThrow().getMetadata().getAttemptCount());
        assertEquals(Instant.parse("2026-01-01T00:00:20Z"), restored.findStep("first").orElseThrow().getMetadata().getCompletedAt());
        assertEquals(StepState.RUNNING, restored.findStep("second").orElseThrow().getState());
        assertEquals(1, restored.findStep("second").orElseThrow().getMetadata().getAttemptCount());
        assertEquals(Instant.parse("2026-01-01T00:00:00Z"), restored.getMetadata().getCreatedAt());
        assertNotNull(restored.getMetadata().getUpdatedAt());
        assertEquals("42", restored.getData().getRequired("chat_id"));
    }

    @Test
    void shouldPreventTwoInstancesFromRestoringSameWorkflowAtOnce() throws Exception {
        WorkflowStorage storage = new WorkflowStorage(new H2StorageProvider("jdbc:h2:mem:resilium-claim-test;DB_CLOSE_DELAY=-1"));
        AtomicInteger executions = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        Workflow persisted = WorkflowBuilder.builder("claim-workflow")
                .runId("claim-run")
                .step("long-step", context -> {
                    executions.incrementAndGet();
                    started.countDown();
                    try {
                        assertTrue(release.await(2, TimeUnit.SECONDS));
                    } catch (InterruptedException interruptedException) {
                        Thread.currentThread().interrupt();
                        return StepResult.INTERRUPTED;
                    }
                    return StepResult.SUCCESS;
                })
                .next()
                .build();

        storage.create(persisted);

        Resilium first = Resilium.builder()
                .storage(storage)
                .ownerId("instance-a")
                .leaseMillis(5_000)
                .register("claim-workflow", () -> WorkflowBuilder.builder("claim-workflow")
                        .step("long-step", context -> {
                            executions.incrementAndGet();
                            started.countDown();
                            try {
                                assertTrue(release.await(2, TimeUnit.SECONDS));
                            } catch (InterruptedException interruptedException) {
                                Thread.currentThread().interrupt();
                                return StepResult.INTERRUPTED;
                            }
                            return StepResult.SUCCESS;
                        })
                        .next()
                        .build())
                .build();

        Resilium second = Resilium.builder()
                .storage(storage)
                .ownerId("instance-b")
                .leaseMillis(5_000)
                .register("claim-workflow", () -> WorkflowBuilder.builder("claim-workflow")
                        .step("long-step", context -> {
                            executions.incrementAndGet();
                            return StepResult.SUCCESS;
                        })
                        .next()
                        .build())
                .build();

        try {
            CompletableFuture<Void> firstStart = CompletableFuture.runAsync(first::start);
            assertTrue(started.await(2, TimeUnit.SECONDS));

            second.start();

            assertEquals(1, executions.get());
            assertEquals("instance-a", second.find("claim-run").orElseThrow().getMetadata().getClaimedBy());

            release.countDown();
            firstStart.join();

            Workflow restored = first.find("claim-run").orElseThrow();
            assertEquals(StepState.COMPLETED, restored.findStep("long-step").orElseThrow().getState());
        } finally {
            release.countDown();
            first.close();
            second.close();
        }
    }

    @Test
    void shouldRejectStaleWorkflowUpdatesWithOptimisticLocking() {
        WorkflowStorage storage = new WorkflowStorage(new H2StorageProvider("jdbc:h2:mem:resilium-version-test;DB_CLOSE_DELAY=-1"));
        Workflow created = WorkflowBuilder.builder("versioned-workflow")
                .runId("versioned-run")
                .step("step", context -> StepResult.SUCCESS)
                .next()
                .build();

        storage.create(created);

        Workflow fresh = storage.find("versioned-run", workflowId -> WorkflowBuilder.builder("versioned-workflow")
                        .runId("versioned-run")
                        .step("step", context -> StepResult.SUCCESS)
                        .next()
                        .build())
                .orElseThrow();
        Workflow stale = storage.find("versioned-run", workflowId -> WorkflowBuilder.builder("versioned-workflow")
                        .runId("versioned-run")
                        .step("step", context -> StepResult.SUCCESS)
                        .next()
                        .build())
                .orElseThrow();

        fresh.getData().put("status", "fresh");
        storage.update(fresh);

        stale.getData().put("status", "stale");
        assertThrows(WorkflowOptimisticLockException.class, () -> storage.update(stale));
    }

    @Test
    void shouldResumeWorkflowFromFileBasedSqliteStorage() throws Exception {
        Path tempDirectory = Files.createTempDirectory("resilium-sqlite-recovery");
        Path databaseFile = tempDirectory.resolve("resilium.db");
        String jdbcUrl = "jdbc:sqlite:" + databaseFile.toAbsolutePath();

        try {
            WorkflowStorage seedStorage = new WorkflowStorage(new SqliteStorageProvider(jdbcUrl));
            Workflow persisted = WorkflowBuilder.builder("sqlite-recovery")
                    .runId("sqlite-recovery-run")
                    .step("prepare", context -> StepResult.SUCCESS)
                    .next()
                    .step("send", context -> StepResult.SUCCESS)
                    .depend("prepare")
                    .build()
                    .next()
                    .build();

            persisted.findStep("prepare").orElseThrow()
                    .setState(StepState.COMPLETED)
                    .setResult(StepResult.SUCCESS);
            persisted.findStep("send").orElseThrow()
                    .setState(StepState.RUNNING);
            persisted.getData().put("payload", "hello");

            seedStorage.create(persisted);
            seedStorage.update(persisted, persisted.findStep("prepare").orElseThrow());
            seedStorage.update(persisted, persisted.findStep("send").orElseThrow());

            AtomicInteger resumed = new AtomicInteger();
            try (Resilium resilium = Resilium.builder()
                    .storage(new WorkflowStorage(new SqliteStorageProvider(jdbcUrl)))
                    .register("sqlite-recovery", () -> WorkflowBuilder.builder("sqlite-recovery")
                            .runId("sqlite-recovery-run")
                            .step("prepare", context -> {
                                throw new AssertionError("Completed SQLite step must not execute again");
                            })
                            .next()
                            .step("send", context -> {
                                resumed.incrementAndGet();
                                assertEquals("hello", context.getRequiredData("payload"));
                                context.putData("sent", "true");
                                return StepResult.SUCCESS;
                            })
                            .depend("prepare")
                            .build()
                            .next()
                            .build())
                    .build()) {
                resilium.start();

                assertEquals(1, resumed.get());
                Workflow restored = resilium.find("sqlite-recovery-run").orElseThrow();
                assertEquals(StepState.COMPLETED, restored.findStep("prepare").orElseThrow().getState());
                assertEquals(StepState.COMPLETED, restored.findStep("send").orElseThrow().getState());
                assertEquals("true", restored.getData().getRequired("sent"));
            }
        } finally {
            deleteDirectory(tempDirectory);
        }
    }

    @Test
    void shouldWakeScheduledWorkflowAfterSqliteRestart() throws Exception {
        Path tempDirectory = Files.createTempDirectory("resilium-sqlite-scheduled");
        Path databaseFile = tempDirectory.resolve("resilium.db");
        String jdbcUrl = "jdbc:sqlite:" + databaseFile.toAbsolutePath();
        AtomicInteger executions = new AtomicInteger();

        try {
            try (Resilium first = Resilium.builder()
                    .storage(new WorkflowStorage(new SqliteStorageProvider(jdbcUrl)))
                    .schedulerPollIntervalMillis(10_000)
                    .register("scheduled-restart", () -> WorkflowBuilder.builder("scheduled-restart")
                            .step("send", context -> StepResult.SUCCESS)
                            .notBefore(Instant.now().plusMillis(250))
                            .next()
                            .build())
                    .build()) {
                Workflow suspended = first.execute("scheduled-restart", "scheduled-run", new WorkflowData());
                assertEquals(WorkflowState.SUSPENDED, suspended.getState());
            }

            try (Resilium second = Resilium.builder()
                    .storage(new WorkflowStorage(new SqliteStorageProvider(jdbcUrl)))
                    .schedulerPollIntervalMillis(20)
                    .register("scheduled-restart", () -> WorkflowBuilder.builder("scheduled-restart")
                            .step("send", context -> {
                                executions.incrementAndGet();
                                return StepResult.SUCCESS;
                            })
                            .next()
                            .build())
                    .build()) {
                second.start();
                Workflow completed = awaitState(second, "scheduled-run", WorkflowState.COMPLETED, Duration.ofSeconds(3));
                assertEquals(1, executions.get());
                assertEquals(StepState.COMPLETED, completed.findStep("send").orElseThrow().getState());
            }
        } finally {
            deleteDirectory(tempDirectory);
        }
    }

    private Workflow awaitState(Resilium resilium, String workflowId, WorkflowState expected, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            Workflow workflow = resilium.find(workflowId).orElseThrow();
            if (workflow.getState() == expected) {
                return workflow;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("Workflow did not reach state " + expected + ": " + workflowId);
    }

    private void deleteDirectory(Path directory) throws IOException {
        if (!Files.exists(directory)) {
            return;
        }

        try (var paths = Files.walk(directory)) {
            paths.sorted(Comparator.reverseOrder())
                    .forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (IOException exception) {
                            throw new RuntimeException(exception);
                        }
                    });
        } catch (RuntimeException runtimeException) {
            if (runtimeException.getCause() instanceof IOException ioException) {
                throw ioException;
            }
            throw runtimeException;
        }
    }
}
