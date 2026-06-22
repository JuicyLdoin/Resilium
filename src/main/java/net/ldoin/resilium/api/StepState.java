package net.ldoin.resilium.api;

public enum StepState {

    CREATED,
    RESTORED,
    WAITING,
    RUNNING,
    COMPLETED,
    FAILED,
    INTERRUPTED,
    SKIPPED;

    public boolean isReadyToExecute() {
        return this == CREATED || this == RESTORED || this == WAITING;
    }

    public boolean isProceed() {
        return isTerminal();
    }

    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED || this == INTERRUPTED || this == SKIPPED;
    }
}