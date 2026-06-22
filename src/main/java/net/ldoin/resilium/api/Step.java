package net.ldoin.resilium.api;

@FunctionalInterface
public interface Step {

    StepResult execute(WorkflowContext context);

}