package net.ldoin.resilium.api.exception;

public class CyclicWorkflowDependencyException extends IllegalArgumentException {

    public CyclicWorkflowDependencyException(String message) {
        super(message);
    }
}
