package net.ldoin.resilium;

import net.ldoin.resilium.api.RetryPolicy;
import net.ldoin.resilium.api.StepResult;
import net.ldoin.resilium.api.StepState;
import net.ldoin.resilium.api.Workflow;
import net.ldoin.resilium.api.WorkflowBuilder;
import net.ldoin.resilium.api.WorkflowFailureStrategy;
import net.ldoin.resilium.api.WorkflowState;
import net.ldoin.resilium.api.exception.CyclicWorkflowDependencyException;
import net.ldoin.resilium.engine.WorkflowEngine;
import net.ldoin.resilium.storage.WorkflowStorage;
import net.ldoin.resilium.storage.provider.RuntimeStorageProvider;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

public class WorkflowExecutionTest {

    @Test
    void shouldMarkDependentStepAsSkippedWhenDependencyConditionWasNotMet() {
        Workflow workflow = WorkflowBuilder.builder("skip-workflow")
                .step("source", context -> StepResult.ERROR)
                .next()
                .step("dependent", context -> StepResult.SUCCESS)
                .depend("source")
                .setState(StepState.COMPLETED)
                .setResult(StepResult.SUCCESS)
                .build()
                .next()
                .build();

        new WorkflowEngine().execute(workflow);

        assertEquals(StepState.FAILED, workflow.findStep("source").orElseThrow().getState());
        assertEquals(StepState.SKIPPED, workflow.findStep("dependent").orElseThrow().getState());
        assertEquals(StepResult.SKIPPED, workflow.findStep("dependent").orElseThrow().getResult());
    }

    @Test
    void shouldKeepStepStateAndResultInSyncAfterExecution() {
        Workflow workflow = WorkflowBuilder.builder("state-sync")
                .step("ok", context -> StepResult.SUCCESS)
                .next()
                .step("interrupt", context -> StepResult.INTERRUPTED)
                .next()
                .build();

        new WorkflowEngine().execute(workflow);

        assertEquals(StepState.COMPLETED, workflow.findStep("ok").orElseThrow().getState());
        assertEquals(StepResult.SUCCESS, workflow.findStep("ok").orElseThrow().getResult());
        assertEquals(StepState.INTERRUPTED, workflow.findStep("interrupt").orElseThrow().getState());
        assertEquals(StepResult.INTERRUPTED, workflow.findStep("interrupt").orElseThrow().getResult());
    }

    @Test
    void shouldRestoreUncompletedRuntimeWorkflowAgainstDefinition() {
        WorkflowStorage storage = new WorkflowStorage(new RuntimeStorageProvider());
        Workflow persisted = WorkflowBuilder.builder("restore-runtime")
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
        persisted.findStep("second").orElseThrow()
                .setState(StepState.RUNNING);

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
        assertEquals(StepState.RUNNING, restored.findStep("second").orElseThrow().getState());
    }

    @Test
    void shouldCascadeSkippedStateToTransitiveDependents() {
        Workflow workflow = WorkflowBuilder.builder("cascade-skip")
                .step("root", context -> StepResult.ERROR)
                .next()
                .step("middle", context -> StepResult.SUCCESS)
                .depend("root")
                .build()
                .next()
                .step("leaf", context -> StepResult.SUCCESS)
                .depend("middle")
                .build()
                .next()
                .build();

        new WorkflowEngine().execute(workflow);

        assertEquals(StepState.FAILED, workflow.findStep("root").orElseThrow().getState());
        assertEquals(StepState.SKIPPED, workflow.findStep("middle").orElseThrow().getState());
        assertEquals(StepResult.SKIPPED, workflow.findStep("middle").orElseThrow().getResult());
        assertEquals(StepState.SKIPPED, workflow.findStep("leaf").orElseThrow().getState());
        assertEquals(StepResult.SKIPPED, workflow.findStep("leaf").orElseThrow().getResult());
    }

    @Test
    void shouldRetryFlakyStepUntilSuccess() {
        AtomicInteger attempts = new AtomicInteger();
        Workflow workflow = WorkflowBuilder.builder("retry-workflow")
                .step("flaky", context -> {
                    if (attempts.incrementAndGet() < 3) {
                        throw new IllegalStateException("boom");
                    }
                    return StepResult.SUCCESS;
                })
                .retry(new RetryPolicy(3))
                .next()
                .build();

        new WorkflowEngine().execute(workflow);

        assertEquals(3, attempts.get());
        assertEquals(StepState.COMPLETED, workflow.findStep("flaky").orElseThrow().getState());
        assertEquals(StepResult.SUCCESS, workflow.findStep("flaky").orElseThrow().getResult());
        assertEquals(3, workflow.findStep("flaky").orElseThrow().getMetadata().getAttemptCount());
    }

    @Test
    void shouldInterruptTimedOutStepAndSkipRemainingWhenConfigured() {
        Workflow workflow = WorkflowBuilder.builder("timeout-workflow")
                .onInterrupted(WorkflowFailureStrategy.SKIP_REMAINING)
                .step("slow", context -> {
                    try {
                        Thread.sleep(200);
                    } catch (InterruptedException interruptedException) {
                        throw new RuntimeException(interruptedException);
                    }
                    return StepResult.SUCCESS;
                })
                .timeoutMillis(25)
                .next()
                .step("after", context -> StepResult.SUCCESS)
                .next()
                .build();

        new WorkflowEngine().execute(workflow);

        assertEquals(StepState.INTERRUPTED, workflow.findStep("slow").orElseThrow().getState());
        assertEquals(StepResult.INTERRUPTED, workflow.findStep("slow").orElseThrow().getResult());
        assertNotNull(workflow.findStep("slow").orElseThrow().getException());
        assertEquals(StepState.SKIPPED, workflow.findStep("after").orElseThrow().getState());
        assertNotNull(workflow.findStep("slow").orElseThrow().getMetadata().getCompletedAt());
    }

    @Test
    void shouldRejectCyclicDependencies() {
        Workflow workflow = WorkflowBuilder.builder("cyclic-workflow")
                .step("first", context -> StepResult.SUCCESS)
                .depend("second")
                .build()
                .next()
                .step("second", context -> StepResult.SUCCESS)
                .depend("first")
                .build()
                .next()
                .build();

        assertThrows(CyclicWorkflowDependencyException.class, () -> new WorkflowEngine().execute(workflow));
    }

    @Test
    void shouldExecuteIndependentStepsInParallelWhenEnabled() {
        CountDownLatch started = new CountDownLatch(2);
        AtomicInteger current = new AtomicInteger();
        AtomicInteger maxConcurrent = new AtomicInteger();

        Workflow workflow = WorkflowBuilder.builder("parallel-workflow")
                .parallel(2)
                .step("left", context -> {
                    int running = current.incrementAndGet();
                    maxConcurrent.accumulateAndGet(running, Math::max);
                    started.countDown();
                    try {
                        assertTrue(started.await(1, TimeUnit.SECONDS));
                    } catch (InterruptedException interruptedException) {
                        Thread.currentThread().interrupt();
                        return StepResult.INTERRUPTED;
                    }
                    current.decrementAndGet();
                    return StepResult.SUCCESS;
                })
                .next()
                .step("right", context -> {
                    int running = current.incrementAndGet();
                    maxConcurrent.accumulateAndGet(running, Math::max);
                    started.countDown();
                    try {
                        assertTrue(started.await(1, TimeUnit.SECONDS));
                    } catch (InterruptedException interruptedException) {
                        Thread.currentThread().interrupt();
                        return StepResult.INTERRUPTED;
                    }
                    current.decrementAndGet();
                    return StepResult.SUCCESS;
                })
                .next()
                .step("after", context -> StepResult.SUCCESS)
                .depend("left")
                .build()
                .depend("right")
                .build()
                .next()
                .build();

        new WorkflowEngine().execute(workflow);

        assertEquals(StepState.COMPLETED, workflow.findStep("left").orElseThrow().getState());
        assertEquals(StepState.COMPLETED, workflow.findStep("right").orElseThrow().getState());
        assertEquals(StepState.COMPLETED, workflow.findStep("after").orElseThrow().getState());
        assertTrue(maxConcurrent.get() >= 2);
    }

    @Test
    void shouldSuspendWorkflowUntilScheduledDateWithoutBlockingThread() {
        Instant scheduledAt = Instant.now().plusSeconds(5);
        AtomicInteger executions = new AtomicInteger();
        Workflow workflow = WorkflowBuilder.builder("scheduled-workflow")
                .step("later", context -> {
                    executions.incrementAndGet();
                    return StepResult.SUCCESS;
                })
                .notBefore(scheduledAt)
                .next()
                .build();

        assertTimeoutPreemptively(Duration.ofSeconds(1), () -> new WorkflowEngine().execute(workflow));

        assertEquals(0, executions.get());
        assertEquals(StepState.WAITING, workflow.findStep("later").orElseThrow().getState());
        assertEquals(scheduledAt, workflow.findStep("later").orElseThrow().getMetadata().getNextExecutionAt());
        assertEquals(WorkflowState.SUSPENDED, workflow.getState());
        assertEquals(scheduledAt, workflow.getNextExecutionAt().orElseThrow());
    }

    @Test
    void shouldNotDeadlockParallelWorkflowWithBoundedStepExecutor() {
        ExecutorService stepExecutor = Executors.newFixedThreadPool(2);
        WorkflowEngine engine = new WorkflowEngine(
                new WorkflowStorage(new RuntimeStorageProvider()),
                java.util.List.of(),
                stepExecutor
        );
        Workflow workflow = WorkflowBuilder.builder("bounded-parallel")
                .parallel(2)
                .step("left", context -> StepResult.SUCCESS)
                .next()
                .step("right", context -> StepResult.SUCCESS)
                .next()
                .build();

        try {
            assertTimeoutPreemptively(Duration.ofSeconds(2), () -> engine.execute(workflow));
            assertEquals(WorkflowState.COMPLETED, workflow.getState());
        } finally {
            engine.close();
            stepExecutor.shutdownNow();
        }
    }

    @Test
    void shouldPersistDelayedRetryInsteadOfSleeping() {
        AtomicInteger attempts = new AtomicInteger();
        Workflow workflow = WorkflowBuilder.builder("delayed-retry")
                .step("remote-call", context -> {
                    attempts.incrementAndGet();
                    return StepResult.ERROR;
                })
                .retry(3, 5_000)
                .next()
                .build();

        assertTimeoutPreemptively(Duration.ofSeconds(1), () -> new WorkflowEngine().execute(workflow));

        assertEquals(1, attempts.get());
        assertEquals(StepState.WAITING, workflow.findStep("remote-call").orElseThrow().getState());
        assertEquals(WorkflowState.SUSPENDED, workflow.getState());
        assertTrue(workflow.getNextExecutionAt().orElseThrow().isAfter(Instant.now()));
    }

    @Test
    void shouldFailStepWhenDynamicScheduleCannotBeResolved() {
        Workflow workflow = WorkflowBuilder.builder("broken-schedule")
                .step("scheduled", context -> StepResult.SUCCESS)
                .scheduleAt(context -> {
                    throw new IllegalArgumentException("bad date");
                })
                .next()
                .build();

        new WorkflowEngine().execute(workflow);

        assertEquals(StepState.FAILED, workflow.findStep("scheduled").orElseThrow().getState());
        assertEquals(WorkflowState.FAILED, workflow.getState());
        assertEquals("bad date", workflow.findStep("scheduled").orElseThrow().getException().getMessage());
    }
}
