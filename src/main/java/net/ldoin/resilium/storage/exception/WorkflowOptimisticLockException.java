package net.ldoin.resilium.storage.exception;

public class WorkflowOptimisticLockException extends IllegalStateException {

    public WorkflowOptimisticLockException(String message) {
        super(message);
    }
}
