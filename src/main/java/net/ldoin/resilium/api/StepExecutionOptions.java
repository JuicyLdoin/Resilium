package net.ldoin.resilium.api;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public class StepExecutionOptions {

    private RetryPolicy retryPolicy;
    private Long timeoutMillis;
    private Instant notBefore;
    private StepSchedule schedule;
    private long delayAfterDependenciesMillis;

    public StepExecutionOptions() {
        this(RetryPolicy.none(), null, null, 0);
    }

    public StepExecutionOptions(RetryPolicy retryPolicy, Long timeoutMillis) {
        this(retryPolicy, timeoutMillis, null, 0);
    }

    public StepExecutionOptions(RetryPolicy retryPolicy, Long timeoutMillis, Instant notBefore, long delayAfterDependenciesMillis) {
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "Retry policy cannot be null");
        setTimeoutMillis(timeoutMillis);
        this.notBefore = notBefore;
        setDelayAfterDependenciesMillis(delayAfterDependenciesMillis);
    }

    public RetryPolicy getRetryPolicy() {
        return retryPolicy;
    }

    public Long getTimeoutMillis() {
        return timeoutMillis;
    }

    public Instant getNotBefore() {
        return notBefore;
    }

    public long getDelayAfterDependenciesMillis() {
        return delayAfterDependenciesMillis;
    }

    public StepSchedule getSchedule() {
        return schedule;
    }

    public StepExecutionOptions setRetryPolicy(RetryPolicy retryPolicy) {
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "Retry policy cannot be null");
        return this;
    }

    public StepExecutionOptions setTimeoutMillis(Long timeoutMillis) {
        if (timeoutMillis != null && timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be greater than 0");
        }

        this.timeoutMillis = timeoutMillis;
        return this;
    }

    public StepExecutionOptions setNotBefore(Instant notBefore) {
        this.notBefore = Objects.requireNonNull(notBefore, "notBefore cannot be null");
        return this;
    }

    public StepExecutionOptions setSchedule(StepSchedule schedule) {
        this.schedule = Objects.requireNonNull(schedule, "Schedule cannot be null");
        return this;
    }

    public Instant resolveNotBefore(WorkflowContext context) {
        Instant resolved = schedule == null ? null : schedule.resolve(context);
        if (notBefore == null) {
            return resolved;
        }

        if (resolved == null || notBefore.isAfter(resolved)) {
            return notBefore;
        }

        return resolved;
    }

    public StepExecutionOptions setDelayAfterDependencies(Duration delay) {
        Objects.requireNonNull(delay, "Delay cannot be null");
        if (delay.isNegative()) {
            throw new IllegalArgumentException("Delay cannot be negative");
        }

        return setDelayAfterDependenciesMillis(delay.toMillis());
    }

    public StepExecutionOptions setDelayAfterDependenciesMillis(long delayAfterDependenciesMillis) {
        if (delayAfterDependenciesMillis < 0) {
            throw new IllegalArgumentException("delayAfterDependenciesMillis cannot be negative");
        }

        this.delayAfterDependenciesMillis = delayAfterDependenciesMillis;
        return this;
    }
}