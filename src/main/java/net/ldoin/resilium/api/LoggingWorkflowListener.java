package net.ldoin.resilium.api;

public class LoggingWorkflowListener implements WorkflowListener {

    private static final System.Logger LOGGER = System.getLogger(LoggingWorkflowListener.class.getName());

    @Override
    public void onWorkflowStart(Workflow workflow) {
        LOGGER.log(System.Logger.Level.INFO, "event=workflow_start workflowId={0}", workflow.getId());
    }

    @Override
    public void onStepStart(Workflow workflow, StepEntry stepEntry) {
        LOGGER.log(
                System.Logger.Level.INFO,
                "event=step_start workflowId={0} stepId={1} attempt={2}",
                workflow.getId(),
                stepEntry.getId(),
                stepEntry.getMetadata().getAttemptCount()
        );
    }

    @Override
    public void onStepScheduled(Workflow workflow, StepEntry stepEntry) {
        LOGGER.log(
                System.Logger.Level.INFO,
                "event=step_scheduled workflowId={0} stepId={1} nextExecutionAt={2}",
                workflow.getId(),
                stepEntry.getId(),
                stepEntry.getMetadata().getNextExecutionAt()
        );
    }

    @Override
    public void onStepRetry(Workflow workflow, StepEntry stepEntry, int nextAttempt, Exception failure) {
        LOGGER.log(
                System.Logger.Level.WARNING,
                "event=step_retry workflowId={0} stepId={1} nextAttempt={2} error={3}",
                workflow.getId(),
                stepEntry.getId(),
                nextAttempt,
                failure == null ? "null" : failure.getMessage()
        );
    }

    @Override
    public void onStepFinish(Workflow workflow, StepEntry stepEntry) {
        LOGGER.log(
                System.Logger.Level.INFO,
                "event=step_finish workflowId={0} stepId={1} state={2} result={3}",
                workflow.getId(),
                stepEntry.getId(),
                stepEntry.getState(),
                stepEntry.getResult()
        );
    }

    @Override
    public void onWorkflowCancelled(Workflow workflow) {
        LOGGER.log(System.Logger.Level.WARNING, "event=workflow_cancel workflowId={0}", workflow.getId());
    }

    @Override
    public void onWorkflowSuspended(Workflow workflow, java.time.Instant nextExecutionAt) {
        LOGGER.log(
                System.Logger.Level.INFO,
                "event=workflow_suspended workflowId={0} nextExecutionAt={1}",
                workflow.getId(),
                nextExecutionAt
        );
    }

    @Override
    public void onWorkflowFinish(Workflow workflow) {
        LOGGER.log(
                System.Logger.Level.INFO,
                "event=workflow_finish workflowId={0} state={1}",
                workflow.getId(),
                WorkflowSnapshot.from(workflow).toJson()
        );
    }
}