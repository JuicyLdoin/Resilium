package net.ldoin.resilium.definition;

import net.ldoin.resilium.api.RetryPolicy;
import net.ldoin.resilium.api.StepDepend;
import net.ldoin.resilium.api.StepEntry;
import net.ldoin.resilium.api.StepExecutionOptions;
import net.ldoin.resilium.api.StepMetadata;
import net.ldoin.resilium.api.StepResult;
import net.ldoin.resilium.api.StepSchedule;
import net.ldoin.resilium.api.StepState;
import net.ldoin.resilium.api.Workflow;
import net.ldoin.resilium.api.WorkflowData;
import net.ldoin.resilium.api.WorkflowExecutionOptions;
import net.ldoin.resilium.api.WorkflowFailureStrategy;
import net.ldoin.resilium.api.WorkflowMetadata;

import java.util.ArrayList;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

public final class WorkflowTemplate {

    private final String definitionId;
    private final WorkflowExecutionOptions executionOptions;
    private final WorkflowData defaultData;
    private final List<DeclaredStep> steps;

    private WorkflowTemplate(String definitionId) {
        this.definitionId = Objects.requireNonNull(definitionId, "Definition id cannot be null");
        this.executionOptions = new WorkflowExecutionOptions();
        this.defaultData = new WorkflowData();
        this.steps = new ArrayList<>();
    }

    public static WorkflowTemplate define(String definitionId) {
        return new WorkflowTemplate(definitionId);
    }

    public WorkflowTemplate onError(WorkflowFailureStrategy strategy) {
        executionOptions.setOnError(strategy);
        return this;
    }

    public WorkflowTemplate onInterrupted(WorkflowFailureStrategy strategy) {
        executionOptions.setOnInterrupted(strategy);
        return this;
    }

    public WorkflowTemplate parallel() {
        executionOptions.setMaxParallelism(Math.max(2, Runtime.getRuntime().availableProcessors()));
        return this;
    }

    public WorkflowTemplate parallel(int maxParallelism) {
        executionOptions.setMaxParallelism(maxParallelism);
        return this;
    }

    public WorkflowTemplate data(String key, String value) {
        defaultData.put(key, value);
        return this;
    }

    public WorkflowStepRegistration step(WorkflowStepDefinition step) {
        DeclaredStep declaredStep = new DeclaredStep(step);
        steps.add(declaredStep);
        return new WorkflowStepRegistration(this, declaredStep);
    }

    public Workflow build() {
        List<StepEntry> entries = new ArrayList<>();
        for (DeclaredStep declaredStep : steps) {
            entries.add(new StepEntry(
                    declaredStep.step().getStepId(),
                    declaredStep.step(),
                    List.copyOf(declaredStep.depends()),
                    declaredStep.executionOptions(),
                    new StepMetadata()
            ));
        }

        return new Workflow(
                definitionId,
                definitionId,
                entries,
                new WorkflowExecutionOptions(
                        executionOptions.getOnError(),
                        executionOptions.getOnInterrupted(),
                        executionOptions.getMaxParallelism()
                ),
                new WorkflowMetadata(),
                new WorkflowData(defaultData.asMap())
        );
    }

    public static final class WorkflowStepRegistration {

        private final WorkflowTemplate template;
        private final DeclaredStep step;

        private WorkflowStepRegistration(WorkflowTemplate template, DeclaredStep step) {
            this.template = template;
            this.step = step;
        }

        public WorkflowStepRegistration dependsOn(String stepId) {
            step.depends().add(new StepDepend(stepId));
            return this;
        }

        public WorkflowStepRegistration dependsOn(WorkflowStepDefinition workflowStep) {
            return dependsOn(workflowStep.getStepId());
        }

        public WorkflowStepRegistration dependsOn(Class<? extends WorkflowStepDefinition> stepClass) {
            return dependsOn(template.resolveRegisteredStepId(stepClass));
        }

        public WorkflowStepRegistration dependsOn(String stepId, StepState expectedState, StepResult expectedResult) {
            step.depends().add(new StepDepend(stepId, expectedState, expectedResult));
            return this;
        }

        public WorkflowStepRegistration dependsOn(WorkflowStepDefinition workflowStep, StepState expectedState, StepResult expectedResult) {
            return dependsOn(workflowStep.getStepId(), expectedState, expectedResult);
        }

        public WorkflowStepRegistration retry(int maxAttempts) {
            step.executionOptions().setRetryPolicy(new RetryPolicy(maxAttempts));
            return this;
        }

        public WorkflowStepRegistration retry(int maxAttempts, long delayMillis) {
            step.executionOptions().setRetryPolicy(new RetryPolicy(maxAttempts, delayMillis));
            return this;
        }

        public WorkflowStepRegistration retry(RetryPolicy retryPolicy) {
            step.executionOptions().setRetryPolicy(retryPolicy);
            return this;
        }

        public WorkflowStepRegistration retryExponential(int maxAttempts, long initialDelayMillis, long maxDelayMillis) {
            step.executionOptions().setRetryPolicy(RetryPolicy.exponential(maxAttempts, initialDelayMillis, maxDelayMillis));
            return this;
        }

        public WorkflowStepRegistration timeoutMillis(long timeoutMillis) {
            step.executionOptions().setTimeoutMillis(timeoutMillis);
            return this;
        }

        public WorkflowStepRegistration notBefore(Instant instant) {
            step.executionOptions().setNotBefore(instant);
            return this;
        }

        public WorkflowStepRegistration at(Instant instant) {
            return notBefore(instant);
        }

        public WorkflowStepRegistration scheduleAt(StepSchedule schedule) {
            step.executionOptions().setSchedule(schedule);
            return this;
        }

        public WorkflowStepRegistration delay(Duration delay) {
            step.executionOptions().setDelayAfterDependencies(delay);
            return this;
        }

        public WorkflowStepRegistration delayMillis(long delayMillis) {
            step.executionOptions().setDelayAfterDependenciesMillis(delayMillis);
            return this;
        }

        public WorkflowTemplate next() {
            return template;
        }
    }

    private record DeclaredStep(
            WorkflowStepDefinition step,
            List<StepDepend> depends,
            StepExecutionOptions executionOptions
    ) {

        private DeclaredStep(WorkflowStepDefinition step) {
            this(
                    Objects.requireNonNull(step, "Step cannot be null"),
                    new ArrayList<>(),
                    new StepExecutionOptions()
            );
        }
    }

    private String resolveRegisteredStepId(Class<? extends WorkflowStepDefinition> stepClass) {
        for (DeclaredStep declaredStep : steps) {
            if (stepClass.isInstance(declaredStep.step())) {
                return declaredStep.step().getStepId();
            }
        }

        return StepIds.resolve(stepClass);
    }
}