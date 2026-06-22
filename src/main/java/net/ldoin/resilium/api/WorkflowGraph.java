package net.ldoin.resilium.api;

import net.ldoin.resilium.api.exception.CyclicWorkflowDependencyException;
import net.ldoin.resilium.api.exception.UnknownDependEntryException;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

public class WorkflowGraph {

    private final String workflowId;
    private final Map<String, StepEntry> stepsRegistry;

    public WorkflowGraph(Workflow workflow) {
        Objects.requireNonNull(workflow, "Workflow cannot be null");

        this.workflowId = workflow.getId();
        this.stepsRegistry = Collections.unmodifiableMap(
                workflow.getSteps().stream()
                        .collect(Collectors.toMap(
                                StepEntry::getId,
                                step -> step,
                                (left, right) -> {
                                    throw new IllegalArgumentException("Duplicate step id '" + left.getId() + "' in workflow '" + workflowId + "'");
                                }
                        ))
        );

        proceedGraph();
    }

    protected void proceedGraph() {
        for (StepEntry entry : stepsRegistry.values()) {
            for (StepDepend depend : entry.getDepends()) {
                StepEntry dependEntry = stepsRegistry.get(depend.getId());
                if (dependEntry == null) {
                    handleUnknownDependency(entry.getId(), depend.getId());
                }
            }
        }

        validateAcyclicGraph();
    }

    private void handleUnknownDependency(String currentStepId, String dependStepId) {
        throw new UnknownDependEntryException(String.format(
                "Dependency '%s' required for step '%s' was not found in Workflow Graph '%s'",
                dependStepId, currentStepId, workflowId
        ));
    }

    private void validateAcyclicGraph() {
        Set<String> visiting = new HashSet<>();
        Set<String> visited = new HashSet<>();
        for (StepEntry entry : stepsRegistry.values()) {
            visit(entry, visiting, visited);
        }
    }

    private void visit(StepEntry entry, Set<String> visiting, Set<String> visited) {
        if (visited.contains(entry.getId())) {
            return;
        }

        if (!visiting.add(entry.getId())) {
            throw new CyclicWorkflowDependencyException("Cyclic dependency detected in workflow '" + workflowId + "' at step '" + entry.getId() + "'");
        }

        for (StepDepend depend : entry.getDepends()) {
            StepEntry dependency = stepsRegistry.get(depend.getId());
            if (dependency != null) {
                visit(dependency, visiting, visited);
            }
        }

        visiting.remove(entry.getId());
        visited.add(entry.getId());
    }

    public List<StepEntry> initializeStepSchedules(WorkflowContext context, Instant now) {
        List<StepEntry> initialized = new ArrayList<>();
        for (StepEntry entry : stepsRegistry.values()) {
            if (!entry.isReadyToExecute() || context.isAlreadyProcessed(entry.getId())) {
                continue;
            }

            if (!entry.getDepends().isEmpty() && !areDependenciesSatisfied(entry.getDepends(), context)) {
                continue;
            }

            if (entry.getMetadata().getNextExecutionAt() != null) {
                continue;
            }

            Instant scheduledAt = context.initializeStepSchedule(entry.getId(), now);
            if (scheduledAt != null || entry.isTerminal()) {
                initialized.add(entry);
            }
        }

        return Collections.unmodifiableList(initialized);
    }

    public List<StepEntry> getNextExecutableSteps(WorkflowContext context) {
        return getNextExecutableSteps(context, Instant.now());
    }

    public List<StepEntry> getNextExecutableSteps(WorkflowContext context, Instant now) {
        List<StepEntry> readySteps = new ArrayList<>();
        for (StepEntry entry : stepsRegistry.values()) {
            String stepId = entry.getId();
            if (!entry.isReadyToExecute() || context.isAlreadyProcessed(stepId)) {
                continue;
            }

            List<StepDepend> depends = entry.getDepends();
            if (depends.isEmpty()) {
                if (isDue(entry, now)) {
                    readySteps.add(entry);
                }

                continue;
            }

            if (areDependenciesSatisfied(depends, context) && isDue(entry, now)) {
                readySteps.add(entry);
            }
        }

        return Collections.unmodifiableList(readySteps);
    }

    public Optional<Instant> getNextExecutionAt(WorkflowContext context, Instant now) {
        return stepsRegistry.values().stream()
                .filter(StepEntry::isReadyToExecute)
                .filter(step -> !context.isAlreadyProcessed(step.getId()))
                .filter(step -> step.getDepends().isEmpty() || areDependenciesSatisfied(step.getDepends(), context))
                .map(step -> step.getMetadata().getNextExecutionAt())
                .filter(Objects::nonNull)
                .filter(instant -> instant.isAfter(now))
                .min(Instant::compareTo);
    }

    public List<StepEntry> getSkippableSteps(WorkflowContext context) {
        List<StepEntry> blockedSteps = new ArrayList<>();
        for (StepEntry entry : stepsRegistry.values()) {
            if (!entry.isReadyToExecute() || context.isAlreadyProcessed(entry.getId())) {
                continue;
            }

            List<StepDepend> depends = entry.getDepends();
            if (depends.isEmpty()) {
                continue;
            }

            boolean allDependenciesFinished = depends.stream()
                    .allMatch(depend -> context.isStepFinished(depend.getId()));
            if (!allDependenciesFinished) {
                continue;
            }

            if (!areDependenciesSatisfied(depends, context)) {
                blockedSteps.add(entry);
            }
        }

        return Collections.unmodifiableList(blockedSteps);
    }

    private boolean areDependenciesSatisfied(List<StepDepend> depends, WorkflowContext context) {
        for (StepDepend depend : depends) {
            if (!context.isStepFinished(depend.getId())) {
                return false;
            }

            if (!isConditionMet(depend, context.getFinishedStepState(depend.getId()), context.getFinishedStepResult(depend.getId()))) {
                return false;
            }
        }

        return true;
    }

    private boolean isConditionMet(StepDepend depend, StepState actualState, StepResult actualResult) {
        if (depend.getState() != null && !Objects.equals(depend.getState(), actualState)) {
            return false;
        }

        return depend.getResult() == null || Objects.equals(depend.getResult(), actualResult);
    }

    private boolean isDue(StepEntry step, Instant now) {
        Instant nextExecutionAt = step.getMetadata().getNextExecutionAt();
        return nextExecutionAt == null || !nextExecutionAt.isAfter(now);
    }
}