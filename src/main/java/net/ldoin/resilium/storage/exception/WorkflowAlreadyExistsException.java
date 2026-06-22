package net.ldoin.resilium.storage.exception;

public class WorkflowAlreadyExistsException extends IllegalStateException {

    public WorkflowAlreadyExistsException(String message) {
        super(message);
    }

    public WorkflowAlreadyExistsException(String message, Throwable cause) {
        super(message, cause);
    }
}
