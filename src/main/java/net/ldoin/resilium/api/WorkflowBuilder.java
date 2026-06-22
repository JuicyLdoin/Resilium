package net.ldoin.resilium.api;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

public class WorkflowBuilder {

    public static WorkflowBuilder builder(String id) {
        return new WorkflowBuilder(id);
    }

    private final String id;
    private String runId;
    private final List<StepEntry> steps;
    private final WorkflowExecutionOptions executionOptions;

    private WorkflowBuilder(String id) {
        this.id = id;
        this.runId = id;
        this.steps = new ArrayList<>();
        this.executionOptions = new WorkflowExecutionOptions();
    }

    public StepBuilder step(String id, Step step) {
        return new StepBuilder(this, id, step);
    }

    public WorkflowBuilder onError(WorkflowFailureStrategy strategy) {
        executionOptions.setOnError(strategy);
        return this;
    }

    public WorkflowBuilder onInterrupted(WorkflowFailureStrategy strategy) {
        executionOptions.setOnInterrupted(strategy);
        return this;
    }

    public WorkflowBuilder parallel() {
        executionOptions.setMaxParallelism(Math.max(2, Runtime.getRuntime().availableProcessors()));
        return this;
    }

    public WorkflowBuilder parallel(int maxParallelism) {
        executionOptions.setMaxParallelism(maxParallelism);
        return this;
    }

    public Workflow build() {
        return new Workflow(runId, id, steps, executionOptions, new WorkflowMetadata(), new WorkflowData());
    }

    public WorkflowBuilder runId(String runId) {
        this.runId = runId;
        return this;
    }

    public static class StepBuilder {

        private final WorkflowBuilder builder;
        private final String id;
        private final Step step;
        private final List<StepDepend> depends;
        private final StepExecutionOptions executionOptions;

        private StepBuilder(WorkflowBuilder builder, String id, Step step) {
            this.builder = builder;
            this.id = id;
            this.step = step;
            this.depends = new ArrayList<>();
            this.executionOptions = new StepExecutionOptions();
        }

        public DependBuilder depend(String id) {
            return new DependBuilder(this, id);
        }

        public StepBuilder retry(int maxAttempts) {
            executionOptions.setRetryPolicy(new RetryPolicy(maxAttempts));
            return this;
        }

        public StepBuilder retry(int maxAttempts, long delayMillis) {
            executionOptions.setRetryPolicy(new RetryPolicy(maxAttempts, delayMillis));
            return this;
        }

        public StepBuilder retry(RetryPolicy retryPolicy) {
            executionOptions.setRetryPolicy(retryPolicy);
            return this;
        }

        public StepBuilder retryExponential(int maxAttempts, long initialDelayMillis, long maxDelayMillis) {
            executionOptions.setRetryPolicy(RetryPolicy.exponential(maxAttempts, initialDelayMillis, maxDelayMillis));
            return this;
        }

        public StepBuilder timeoutMillis(long timeoutMillis) {
            executionOptions.setTimeoutMillis(timeoutMillis);
            return this;
        }

        public StepBuilder notBefore(Instant instant) {
            executionOptions.setNotBefore(instant);
            return this;
        }

        public StepBuilder at(Instant instant) {
            return notBefore(instant);
        }

        public StepBuilder scheduleAt(StepSchedule schedule) {
            executionOptions.setSchedule(schedule);
            return this;
        }

        public StepBuilder delay(Duration delay) {
            executionOptions.setDelayAfterDependencies(delay);
            return this;
        }

        public StepBuilder delayMillis(long delayMillis) {
            executionOptions.setDelayAfterDependenciesMillis(delayMillis);
            return this;
        }

        private StepEntry buildEntry() {
            return new StepEntry(id, step, depends, executionOptions, new StepMetadata());
        }

        public WorkflowBuilder next() {
            builder.steps.add(buildEntry());
            return builder;
        }

        public static class DependBuilder {

            private final StepBuilder builder;
            private final String id;
            private StepState state;
            private StepResult result;

            public DependBuilder(StepBuilder builder, String id) {
                this.builder = builder;
                this.id = id;
                this.state = StepState.COMPLETED;
                this.result = StepResult.SUCCESS;
            }

            public DependBuilder setState(StepState state) {
                this.state = state;
                return this;
            }

            public DependBuilder setResult(StepResult result) {
                this.result = result;
                return this;
            }

            private StepDepend buildDepend() {
                return new StepDepend(id, state, result);
            }

            public StepBuilder build() {
                builder.depends.add(buildDepend());
                return builder;
            }
        }
    }
}