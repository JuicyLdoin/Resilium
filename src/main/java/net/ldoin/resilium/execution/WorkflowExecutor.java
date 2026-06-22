package net.ldoin.resilium.execution;

import net.ldoin.resilium.api.RetryPolicy;
import net.ldoin.resilium.api.StepEntry;
import net.ldoin.resilium.api.StepResult;
import net.ldoin.resilium.api.StepState;
import net.ldoin.resilium.api.Workflow;
import net.ldoin.resilium.api.WorkflowContext;
import net.ldoin.resilium.api.WorkflowFailureStrategy;
import net.ldoin.resilium.api.WorkflowGraph;
import net.ldoin.resilium.api.WorkflowState;
import net.ldoin.resilium.engine.WorkflowEngine;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class WorkflowExecutor {

    private final WorkflowEngine engine;
    private final ExecutorService stepExecutor;
    private final ExecutorService coordinationExecutor;
    private final boolean ownsStepExecutor;
    private final boolean ownsCoordinationExecutor;

    public WorkflowExecutor(WorkflowEngine engine) {
        this(engine, null, null, true, true);
    }

    public WorkflowExecutor(WorkflowEngine engine, ExecutorService stepExecutor) {
        this(engine, stepExecutor, null, stepExecutor == null, true);
    }

    public WorkflowExecutor(WorkflowEngine engine, ExecutorService stepExecutor, ExecutorService coordinationExecutor,
                            boolean ownsStepExecutor, boolean ownsCoordinationExecutor) {
        this.engine = engine;
        this.stepExecutor = stepExecutor == null ? Executors.newCachedThreadPool() : stepExecutor;
        this.coordinationExecutor = coordinationExecutor == null ? Executors.newCachedThreadPool() : coordinationExecutor;
        this.ownsStepExecutor = stepExecutor == null || ownsStepExecutor;
        this.ownsCoordinationExecutor = coordinationExecutor == null || ownsCoordinationExecutor;
    }

    public WorkflowExecutionOutcome execute(Workflow workflow, WorkflowContext context) {
        WorkflowGraph graph = new WorkflowGraph(workflow);
        context.markWorkflowStarted();
        notifyWorkflowStart(workflow);
        while (true) {
            if (context.isCancellationRequested()) {
                skipRemainingSteps(workflow, context);
                notifyWorkflowCancelled(workflow);
                return finish(workflow, context, WorkflowState.CANCELLED);
            }

            Instant now = Instant.now();
            for (StepEntry scheduledStep : graph.initializeStepSchedules(context, now)) {
                persistStep(workflow, scheduledStep);
                if (scheduledStep.isTerminal()) {
                    notifyStepFinish(workflow, scheduledStep);
                } else {
                    notifyStepScheduled(workflow, scheduledStep);
                }
            }

            List<StepEntry> readySteps = graph.getNextExecutableSteps(context, now);
            if (readySteps.isEmpty()) {
                List<StepEntry> skippedSteps = graph.getSkippableSteps(context);
                if (!skippedSteps.isEmpty()) {
                    for (StepEntry step : skippedSteps) {
                        context.completeStep(step.getId(), StepState.SKIPPED, StepResult.SKIPPED);
                        persistStep(workflow, step);
                        notifyStepFinish(workflow, step);
                    }

                    continue;
                }

                Optional<Instant> nextExecutionAt = graph.getNextExecutionAt(context, now);
                if (nextExecutionAt.isPresent()) {
                    context.markWorkflowSuspended(nextExecutionAt.get());
                    notifyWorkflowSuspended(workflow, nextExecutionAt.get());
                    return WorkflowExecutionOutcome.SUSPENDED;
                }

                return finish(workflow, context, context.resolveFinalState());
            }

            for (List<StepEntry> batch : partitionReadySteps(workflow, readySteps)) {
                List<StepAttemptOutcome> batchResults = executeBatch(workflow, context, batch);
                boolean mustStop = batchResults.stream()
                        .map(StepAttemptOutcome::result)
                        .filter(Objects::nonNull)
                        .anyMatch(result -> shouldSkipRemaining(workflow, result));
                if (mustStop || context.isCancellationRequested()) {
                    skipRemainingSteps(workflow, context);
                    if (context.isCancellationRequested()) {
                        notifyWorkflowCancelled(workflow);
                    }

                    return finish(workflow, context, context.resolveFinalState());
                }
            }
        }
    }

    private WorkflowExecutionOutcome finish(Workflow workflow, WorkflowContext context, WorkflowState finalState) {
        context.markWorkflowFinished(finalState);
        notifyWorkflowFinish(workflow);
        return WorkflowExecutionOutcome.FINISHED;
    }

    private List<List<StepEntry>> partitionReadySteps(Workflow workflow, List<StepEntry> readySteps) {
        int maxParallelism = workflow.getExecutionOptions().getMaxParallelism();
        if (maxParallelism <= 1 || readySteps.size() <= 1) {
            return List.of(readySteps);
        }

        List<List<StepEntry>> batches = new ArrayList<>();
        for (int index = 0; index < readySteps.size(); index += maxParallelism) {
            int end = Math.min(index + maxParallelism, readySteps.size());
            batches.add(readySteps.subList(index, end));
        }

        return batches;
    }

    private List<StepAttemptOutcome> executeBatch(Workflow workflow, WorkflowContext context, List<StepEntry> batch) {
        if (batch.size() == 1 || workflow.getExecutionOptions().getMaxParallelism() <= 1) {
            return List.of(executeStep(workflow, context, batch.get(0)));
        }

        List<CompletableFuture<StepAttemptOutcome>> futures = batch.stream()
                .map(step -> CompletableFuture.supplyAsync(() -> executeStep(workflow, context, step), coordinationExecutor))
                .toList();

        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
        return futures.stream().map(CompletableFuture::join).toList();
    }

    private StepAttemptOutcome executeStep(Workflow workflow, WorkflowContext context, StepEntry step) {
        RetryPolicy retryPolicy = step.getExecutionOptions().getRetryPolicy();
        context.markAsProcessing(step.getId());
        notifyStepStart(workflow, step);
        persistStep(workflow, step);

        Future<StepResult> future = null;
        try {
            future = stepExecutor.submit(() -> step.getStep().execute(context));
            engine.trackRunningStep(workflow.getId(), future);
            StepResult result = awaitStepResult(step, future);
            StepResult finalResult = result == null ? StepResult.SUCCESS : result;
            if (finalResult == StepResult.ERROR && hasAttemptsRemaining(step, retryPolicy)) {
                return scheduleRetry(workflow, context, step, retryPolicy, new IllegalStateException("Step returned ERROR result"));
            }

            step.setException(null);
            context.completeStep(step.getId(), mapState(finalResult), finalResult);
            persistStep(workflow, step);
            notifyStepFinish(workflow, step);
            return StepAttemptOutcome.finished(finalResult);
        } catch (TimeoutException timeoutException) {
            future.cancel(true);
            step.setException(timeoutException);
            context.completeStep(step.getId(), StepState.INTERRUPTED, StepResult.INTERRUPTED);
            persistStep(workflow, step);
            notifyStepFinish(workflow, step);
            return StepAttemptOutcome.finished(StepResult.INTERRUPTED);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            step.setException(interruptedException);
            context.requestCancellation();
            context.completeStep(step.getId(), StepState.INTERRUPTED, StepResult.INTERRUPTED);
            persistStep(workflow, step);
            notifyStepFinish(workflow, step);
            return StepAttemptOutcome.finished(StepResult.INTERRUPTED);
        } catch (CancellationException cancellationException) {
            step.setException(cancellationException);
            context.requestCancellation();
            context.completeStep(step.getId(), StepState.INTERRUPTED, StepResult.INTERRUPTED);
            persistStep(workflow, step);
            notifyStepFinish(workflow, step);
            return StepAttemptOutcome.finished(StepResult.INTERRUPTED);
        } catch (ExecutionException executionException) {
            Throwable cause = executionException.getCause() == null ? executionException : executionException.getCause();
            Exception failure = cause instanceof Exception exception
                    ? exception
                    : new IllegalStateException(cause.getMessage(), cause);
            if (cause instanceof InterruptedException) {
                Thread.currentThread().interrupt();
                step.setException(failure);
                context.requestCancellation();
                context.completeStep(step.getId(), StepState.INTERRUPTED, StepResult.INTERRUPTED);
                persistStep(workflow, step);
                notifyStepFinish(workflow, step);
                return StepAttemptOutcome.finished(StepResult.INTERRUPTED);
            }

            if (hasAttemptsRemaining(step, retryPolicy)) {
                return scheduleRetry(workflow, context, step, retryPolicy, failure);
            }

            step.setException(failure);
            context.completeStep(step.getId(), StepState.FAILED, StepResult.ERROR);
            persistStep(workflow, step);
            notifyStepFinish(workflow, step);
            return StepAttemptOutcome.finished(StepResult.ERROR);
        } finally {
            if (future != null) {
                engine.clearRunningStep(workflow.getId(), future);
            }
        }
    }

    private StepAttemptOutcome scheduleRetry(Workflow workflow, WorkflowContext context, StepEntry step,
                                             RetryPolicy retryPolicy, Exception failure) {
        int nextAttempt = step.getMetadata().getAttemptCount() + 1;
        Instant nextAttemptAt = Instant.now().plusMillis(retryPolicy.getDelayMillis(nextAttempt));
        context.scheduleRetry(step.getId(), nextAttemptAt, failure);
        persistStep(workflow, step);
        notifyStepRetry(workflow, step, nextAttempt, failure);
        return StepAttemptOutcome.scheduledRetry();
    }

    private boolean hasAttemptsRemaining(StepEntry step, RetryPolicy retryPolicy) {
        return step.getMetadata().getAttemptCount() < retryPolicy.getMaxAttempts();
    }

    private StepState mapState(StepResult result) {
        return switch (result) {
            case SUCCESS -> StepState.COMPLETED;
            case INTERRUPTED -> StepState.INTERRUPTED;
            case SKIPPED -> StepState.SKIPPED;
            case ERROR -> StepState.FAILED;
        };
    }

    private StepResult awaitStepResult(StepEntry step, Future<StepResult> future)
            throws ExecutionException, InterruptedException, TimeoutException {
        Long timeoutMillis = step.getExecutionOptions().getTimeoutMillis();
        return timeoutMillis == null ? future.get() : future.get(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    private boolean shouldSkipRemaining(Workflow workflow, StepResult result) {
        if (result == StepResult.ERROR) {
            return workflow.getExecutionOptions().getOnError() == WorkflowFailureStrategy.SKIP_REMAINING;
        }

        if (result == StepResult.INTERRUPTED) {
            return workflow.getExecutionOptions().getOnInterrupted() == WorkflowFailureStrategy.SKIP_REMAINING;
        }

        return false;
    }

    private void skipRemainingSteps(Workflow workflow, WorkflowContext context) {
        List<StepEntry> pendingSteps = new ArrayList<>(workflow.getSteps().stream()
                .filter(step -> !context.isAlreadyProcessed(step.getId()))
                .toList());
        for (StepEntry step : pendingSteps) {
            context.completeStep(step.getId(), StepState.SKIPPED, StepResult.SKIPPED);
            persistStep(workflow, step);
            notifyStepFinish(workflow, step);
        }
    }

    private void persistStep(Workflow workflow, StepEntry step) {
        synchronized (workflow) {
            engine.getStorage().update(workflow, step);
        }
    }

    private void notifyWorkflowStart(Workflow workflow) {
        engine.notifyListeners("workflow start", listener -> listener.onWorkflowStart(workflow));
    }

    private void notifyStepStart(Workflow workflow, StepEntry step) {
        engine.notifyListeners("step start", listener -> listener.onStepStart(workflow, step));
    }

    private void notifyStepScheduled(Workflow workflow, StepEntry step) {
        engine.notifyListeners("step scheduled", listener -> listener.onStepScheduled(workflow, step));
    }

    private void notifyStepRetry(Workflow workflow, StepEntry step, int nextAttempt, Exception failure) {
        engine.notifyListeners("step retry", listener -> listener.onStepRetry(workflow, step, nextAttempt, failure));
    }

    private void notifyStepFinish(Workflow workflow, StepEntry step) {
        engine.notifyListeners("step finish", listener -> listener.onStepFinish(workflow, step));
    }

    private void notifyWorkflowSuspended(Workflow workflow, Instant nextExecutionAt) {
        engine.notifyListeners("workflow suspended", listener -> listener.onWorkflowSuspended(workflow, nextExecutionAt));
    }

    private void notifyWorkflowCancelled(Workflow workflow) {
        engine.notifyListeners("workflow cancelled", listener -> listener.onWorkflowCancelled(workflow));
    }

    private void notifyWorkflowFinish(Workflow workflow) {
        engine.notifyListeners("workflow finish", listener -> listener.onWorkflowFinish(workflow));
    }

    public void shutdown() {
        if (ownsStepExecutor) {
            stepExecutor.shutdownNow();
        }

        if (ownsCoordinationExecutor) {
            coordinationExecutor.shutdownNow();
        }
    }

    private record StepAttemptOutcome(StepResult result, boolean retryScheduled) {

        private static StepAttemptOutcome finished(StepResult result) {
            return new StepAttemptOutcome(result, false);
        }

        private static StepAttemptOutcome scheduledRetry() {
            return new StepAttemptOutcome(null, true);
        }
    }
}