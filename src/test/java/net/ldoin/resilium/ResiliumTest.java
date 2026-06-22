package net.ldoin.resilium;

import net.ldoin.resilium.api.StepEntry;
import net.ldoin.resilium.api.ResiliumRuntime;
import net.ldoin.resilium.api.StepResult;
import net.ldoin.resilium.api.StepState;
import net.ldoin.resilium.api.Workflow;
import net.ldoin.resilium.api.WorkflowData;
import net.ldoin.resilium.api.WorkflowBuilder;
import net.ldoin.resilium.api.WorkflowListener;
import net.ldoin.resilium.api.WorkflowSnapshot;
import net.ldoin.resilium.api.WorkflowState;
import net.ldoin.resilium.definition.AbstractWorkflowDefinition;
import net.ldoin.resilium.definition.AbstractWorkflowStep;
import net.ldoin.resilium.definition.WorkflowTemplate;
import net.ldoin.resilium.storage.WorkflowStorage;
import net.ldoin.resilium.storage.provider.RuntimeStorageProvider;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

public class ResiliumTest {

    @Test
    void shouldExecuteRegisteredWorkflowById() {
        AtomicInteger executed = new AtomicInteger();
        Resilium resilium = Resilium.builder()
                .register("registered-workflow", () -> WorkflowBuilder.builder("registered-workflow")
                        .step("first", context -> {
                            executed.incrementAndGet();
                            return StepResult.SUCCESS;
                        })
                        .next()
                        .build())
                .build();

        Workflow workflow = resilium.execute("registered-workflow");

        assertEquals(1, executed.get());
        assertEquals("registered-workflow", workflow.getDefinitionId());
        assertEquals(StepState.COMPLETED, workflow.findStep("first").orElseThrow().getState());
        assertEquals(StepResult.SUCCESS, workflow.findStep("first").orElseThrow().getResult());
        assertTrue(resilium.exportJson(workflow).contains("\"definitionId\":\"registered-workflow\""));
        assertTrue(resilium.findSnapshot(workflow.getId()).isPresent());
    }

    @Test
    void shouldResumeWorkflowFromRegisteredDefinition() {
        WorkflowStorage storage = new WorkflowStorage(new RuntimeStorageProvider());
        AtomicInteger resumedSteps = new AtomicInteger();
        Resilium resilium = Resilium.builder()
                .storage(storage)
                .register("resume-workflow", () -> WorkflowBuilder.builder("resume-workflow")
                        .step("first", context -> {
                            throw new AssertionError("Completed steps must not be executed again");
                        })
                        .next()
                        .step("second", context -> {
                            resumedSteps.incrementAndGet();
                            return StepResult.SUCCESS;
                        })
                        .depend("first")
                        .build()
                        .next()
                        .build())
                .build();

        Workflow persisted = WorkflowBuilder.builder("resume-workflow")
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

        resilium.start();

        assertEquals(1, resumedSteps.get());
        assertEquals(0, storage.restoreUncompleted().size());
    }

    @Test
    void shouldCancelSubmittedWorkflow() {
        CountDownLatch started = new CountDownLatch(1);
        Resilium resilium = Resilium.builder()
                .runIdGenerator(definitionId -> definitionId + "-run")
                .register("cancel-workflow", () -> WorkflowBuilder.builder("cancel-workflow")
                        .step("slow", context -> {
                            started.countDown();
                            try {
                                while (!context.isCancellationRequested()) {
                                    Thread.sleep(10);
                                }
                            } catch (InterruptedException interruptedException) {
                                Thread.currentThread().interrupt();
                                return StepResult.INTERRUPTED;
                            }
                            return StepResult.INTERRUPTED;
                        })
                        .next()
                        .step("after", context -> StepResult.SUCCESS)
                        .next()
                        .build())
                .build();

        CompletableFuture<Workflow> future = resilium.submit("cancel-workflow");
        try {
            assertTrue(started.await(2, TimeUnit.SECONDS));
        } catch (InterruptedException interruptedException) {
            throw new AssertionError(interruptedException);
        }

        assertTrue(resilium.cancel("cancel-workflow-run"));
        Workflow workflow = future.join();

        assertEquals(StepState.INTERRUPTED, workflow.findStep("slow").orElseThrow().getState());
        assertEquals(StepState.SKIPPED, workflow.findStep("after").orElseThrow().getState());
        assertNotNull(workflow.getMetadata().getCancellationRequestedAt());
        assertFalse(resilium.cancel("cancel-workflow-run"));
    }

    @Test
    void shouldNotifyListenersAboutRetriesAndCompletion() {
        RecordingWorkflowListener listener = new RecordingWorkflowListener();
        AtomicInteger attempts = new AtomicInteger();
        Resilium resilium = Resilium.builder()
                .listener(listener)
                .register("listener-workflow", () -> WorkflowBuilder.builder("listener-workflow")
                        .step("flaky", context -> {
                            if (attempts.incrementAndGet() < 3) {
                                throw new IllegalStateException("boom");
                            }
                            return StepResult.SUCCESS;
                        })
                        .retry(3)
                        .next()
                        .build())
                .build();

        Workflow workflow = resilium.execute("listener-workflow");

        assertEquals(1, listener.workflowStarts.get());
        assertEquals(3, listener.stepStarts.get());
        assertEquals(2, listener.stepRetries.get());
        assertEquals(1, listener.stepFinishes.get());
        assertEquals(1, listener.workflowFinishes.get());
        assertTrue(listener.events.contains("retry:flaky:2"));
        assertTrue(listener.events.contains("finish:flaky:COMPLETED"));
        assertEquals(3, workflow.findStep("flaky").orElseThrow().getMetadata().getAttemptCount());
    }

    @Test
    void shouldGenerateDifferentRunIdsForSameDefinitionAndSupportLookup() {
        Resilium resilium = Resilium.builder()
                .register("bot-message", () -> WorkflowBuilder.builder("bot-message")
                        .step("prepare", context -> {
                            context.putData("message", "hello");
                            return StepResult.SUCCESS;
                        })
                        .next()
                        .step("send", context -> {
                            assertEquals("hello", context.getRequiredData("message"));
                            return StepResult.SUCCESS;
                        })
                        .depend("prepare")
                        .build()
                        .next()
                        .build())
                .build();

        Workflow first = resilium.execute("bot-message");
        Workflow second = resilium.execute("bot-message");

        assertNotEquals(first.getId(), second.getId());
        assertEquals("bot-message", first.getDefinitionId());
        assertEquals("hello", resilium.find(first.getId()).orElseThrow().getData().getRequired("message"));
        WorkflowSnapshot snapshot = resilium.findSnapshot(first.getId()).orElseThrow();
        assertTrue(snapshot.toJson().contains("\"message\":\"hello\""));
    }

    @Test
    void shouldRegisterReadableWorkflowDefinitionClasses() {
        Resilium resilium = Resilium.builder()
                .register(new TelegramReplyWorkflow())
                .build();

        Workflow workflow = resilium.execute(
                "telegram-reply",
                new WorkflowData()
                        .put("chat_id", "42")
                        .put("incoming_text", "hi")
        );

        assertEquals("telegram-reply", workflow.getDefinitionId());
        assertEquals("42", workflow.getData().getRequired("sent_chat_id"));
        assertEquals("hi!", workflow.getData().getRequired("final_text"));
        assertEquals(StepState.COMPLETED, workflow.findStep("prepare-reply").orElseThrow().getState());
        assertEquals(StepState.COMPLETED, workflow.findStep("send-reply").orElseThrow().getState());
        assertEquals("42", resilium.find(workflow.getId()).orElseThrow().getData().getRequired("sent_chat_id"));
    }

    @Test
    void shouldSupportExplicitRuntimeConfiguration() {
        ExecutorService asyncExecutor = Executors.newSingleThreadExecutor();
        ExecutorService stepExecutor = Executors.newFixedThreadPool(2);
        ExecutorService coordinationExecutor = Executors.newFixedThreadPool(2);
        ScheduledExecutorService maintenanceExecutor = Executors.newSingleThreadScheduledExecutor();

        Resilium sharedRuntimeResilium = Resilium.builder()
                .runtime(ResiliumRuntime.builder()
                        .sharedAsyncExecutor(asyncExecutor)
                        .sharedStepExecutor(stepExecutor)
                        .sharedCoordinationExecutor(coordinationExecutor)
                        .sharedMaintenanceExecutor(maintenanceExecutor)
                        .build())
                .register("runtime-workflow", () -> WorkflowBuilder.builder("runtime-workflow")
                        .step("only-step", context -> StepResult.SUCCESS)
                        .next()
                        .build())
                .build();

        sharedRuntimeResilium.close();

        assertFalse(asyncExecutor.isShutdown());
        assertFalse(stepExecutor.isShutdown());
        assertFalse(coordinationExecutor.isShutdown());
        assertFalse(maintenanceExecutor.isShutdown());

        asyncExecutor.shutdownNow();
        stepExecutor.shutdownNow();
        coordinationExecutor.shutdownNow();
        maintenanceExecutor.shutdownNow();

        ExecutorService managedAsyncExecutor = Executors.newSingleThreadExecutor();
        ExecutorService managedStepExecutor = Executors.newFixedThreadPool(2);
        ExecutorService managedCoordinationExecutor = Executors.newFixedThreadPool(2);
        ScheduledExecutorService managedMaintenanceExecutor = Executors.newSingleThreadScheduledExecutor();

        Resilium managedRuntimeResilium = Resilium.builder()
                .runtime(ResiliumRuntime.builder()
                        .managedAsyncExecutor(managedAsyncExecutor)
                        .managedStepExecutor(managedStepExecutor)
                        .managedCoordinationExecutor(managedCoordinationExecutor)
                        .managedMaintenanceExecutor(managedMaintenanceExecutor)
                        .build())
                .register("managed-runtime-workflow", () -> WorkflowBuilder.builder("managed-runtime-workflow")
                        .step("only-step", context -> StepResult.SUCCESS)
                        .next()
                        .build())
                .build();

        managedRuntimeResilium.close();

        assertTrue(managedAsyncExecutor.isShutdown());
        assertTrue(managedStepExecutor.isShutdown());
        assertTrue(managedCoordinationExecutor.isShutdown());
        assertTrue(managedMaintenanceExecutor.isShutdown());
    }

    @Test
    void shouldSubmitParallelWorkflowWithSingleThreadAsyncExecutor() throws Exception {
        ExecutorService asyncExecutor = Executors.newSingleThreadExecutor();
        try (Resilium resilium = Resilium.builder()
                .runtime(ResiliumRuntime.builder()
                        .managedAsyncExecutor(asyncExecutor)
                        .build())
                .register("parallel-submit", () -> WorkflowBuilder.builder("parallel-submit")
                        .parallel(2)
                        .step("left", context -> StepResult.SUCCESS)
                        .next()
                        .step("right", context -> StepResult.SUCCESS)
                        .next()
                        .build())
                .build()) {
            Workflow workflow = resilium.submit("parallel-submit").get(2, TimeUnit.SECONDS);
            assertEquals(WorkflowState.COMPLETED, workflow.getState());
        }
    }

    @Test
    void shouldWakeScheduledWorkflowAutomatically() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        try (Resilium resilium = Resilium.builder()
                .schedulerPollIntervalMillis(20)
                .register("scheduled-message", () -> WorkflowBuilder.builder("scheduled-message")
                        .step("send", context -> {
                            executions.incrementAndGet();
                            return StepResult.SUCCESS;
                        })
                        .delay(Duration.ofMillis(120))
                        .next()
                        .build())
                .build()) {
            Workflow workflow = resilium.execute("scheduled-message");

            assertEquals(WorkflowState.SUSPENDED, workflow.getState());
            Workflow completed = awaitState(resilium, workflow.getId(), WorkflowState.COMPLETED, Duration.ofSeconds(3));
            assertEquals(1, executions.get());
            assertEquals(StepState.COMPLETED, completed.findStep("send").orElseThrow().getState());
        }
    }

    @Test
    void shouldResolveScheduledDateFromWorkflowData() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        Instant sendAt = Instant.now().plusMillis(120);
        try (Resilium resilium = Resilium.builder()
                .schedulerPollIntervalMillis(20)
                .register("data-scheduled-message", () -> WorkflowBuilder.builder("data-scheduled-message")
                        .step("send", context -> {
                            executions.incrementAndGet();
                            return StepResult.SUCCESS;
                        })
                        .scheduleAt(context -> Instant.parse(context.getRequiredData("send_at")))
                        .next()
                        .build())
                .build()) {
            Workflow workflow = resilium.execute(
                    "data-scheduled-message",
                    new WorkflowData().put("send_at", sendAt.toString())
            );

            assertEquals(WorkflowState.SUSPENDED, workflow.getState());
            awaitState(resilium, workflow.getId(), WorkflowState.COMPLETED, Duration.ofSeconds(3));
            assertEquals(1, executions.get());
        }
    }

    @Test
    void shouldCancelSuspendedWorkflow() {
        AtomicInteger executions = new AtomicInteger();
        try (Resilium resilium = Resilium.builder()
                .schedulerPollIntervalMillis(20)
                .register("cancel-suspended", () -> WorkflowBuilder.builder("cancel-suspended")
                        .step("later", context -> {
                            executions.incrementAndGet();
                            return StepResult.SUCCESS;
                        })
                        .notBefore(Instant.now().plusSeconds(30))
                        .next()
                        .build())
                .build()) {
            Workflow workflow = resilium.execute("cancel-suspended");

            assertTrue(resilium.cancel(workflow.getId()));
            Workflow cancelled = resilium.find(workflow.getId()).orElseThrow();
            assertEquals(WorkflowState.CANCELLED, cancelled.getState());
            assertEquals(StepState.SKIPPED, cancelled.findStep("later").orElseThrow().getState());
            assertEquals(0, executions.get());
        }
    }

    @Test
    void shouldExecuteCallerProvidedRunIdOnlyOnce() {
        AtomicInteger executions = new AtomicInteger();
        try (Resilium resilium = Resilium.builder()
                .register("idempotent-api-call", () -> WorkflowBuilder.builder("idempotent-api-call")
                        .step("handle", context -> {
                            executions.incrementAndGet();
                            return StepResult.SUCCESS;
                        })
                        .next()
                        .build())
                .build()) {
            Workflow first = resilium.executeOnce("idempotent-api-call", "request-42", new WorkflowData());
            Workflow second = resilium.executeOnce("idempotent-api-call", "request-42", new WorkflowData());

            assertEquals("request-42", first.getId());
            assertEquals("request-42", second.getId());
            assertEquals(1, executions.get());
        }
    }

    @Test
    void shouldIsolateWorkflowFromBrokenListener() {
        try (Resilium resilium = Resilium.builder()
                .listener(new WorkflowListener() {
                    @Override
                    public void onStepStart(Workflow workflow, StepEntry stepEntry) {
                        throw new IllegalStateException("observability is down");
                    }
                })
                .register("listener-isolation", () -> WorkflowBuilder.builder("listener-isolation")
                        .step("work", context -> StepResult.SUCCESS)
                        .next()
                        .build())
                .build()) {
            Workflow workflow = resilium.execute("listener-isolation");
            assertEquals(WorkflowState.COMPLETED, workflow.getState());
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

    private static class RecordingWorkflowListener implements WorkflowListener {

        private final AtomicInteger workflowStarts = new AtomicInteger();
        private final AtomicInteger stepStarts = new AtomicInteger();
        private final AtomicInteger stepRetries = new AtomicInteger();
        private final AtomicInteger stepFinishes = new AtomicInteger();
        private final AtomicInteger workflowFinishes = new AtomicInteger();
        private final List<String> events = new CopyOnWriteArrayList<>();

        @Override
        public void onWorkflowStart(Workflow workflow) {
            workflowStarts.incrementAndGet();
            events.add("workflow-start:" + workflow.getId());
        }

        @Override
        public void onStepStart(Workflow workflow, StepEntry stepEntry) {
            stepStarts.incrementAndGet();
            events.add("start:" + stepEntry.getId() + ":" + stepEntry.getMetadata().getAttemptCount());
        }

        @Override
        public void onStepRetry(Workflow workflow, StepEntry stepEntry, int nextAttempt, Exception failure) {
            stepRetries.incrementAndGet();
            events.add("retry:" + stepEntry.getId() + ":" + nextAttempt);
        }

        @Override
        public void onStepFinish(Workflow workflow, StepEntry stepEntry) {
            stepFinishes.incrementAndGet();
            events.add("finish:" + stepEntry.getId() + ":" + stepEntry.getState());
        }

        @Override
        public void onWorkflowFinish(Workflow workflow) {
            workflowFinishes.incrementAndGet();
            events.add("workflow-finish:" + workflow.getId());
        }
    }

    private static class TelegramReplyWorkflow extends AbstractWorkflowDefinition {

        @Override
        public String getDefinitionId() {
            return "telegram-reply";
        }

        @Override
        protected void configure(WorkflowTemplate workflow) {
            workflow.data("channel", "telegram")
                    .step(new PrepareReplyStep())
                    .next()
                    .step(new SendReplyStep())
                    .dependsOn(PrepareReplyStep.class)
                    .next();
        }
    }

    private static class PrepareReplyStep extends AbstractWorkflowStep {

        @Override
        public StepResult execute(net.ldoin.resilium.api.WorkflowContext context) {
            context.putData("final_text", context.getRequiredData("incoming_text") + "!");
            return StepResult.SUCCESS;
        }

        @Override
        public String getStepId() {
            return "prepare-reply";
        }
    }

    private static class SendReplyStep extends AbstractWorkflowStep {

        @Override
        public StepResult execute(net.ldoin.resilium.api.WorkflowContext context) {
            context.putData("sent_chat_id", context.getRequiredData("chat_id"));
            return StepResult.SUCCESS;
        }

        @Override
        public String getStepId() {
            return "send-reply";
        }
    }
}
