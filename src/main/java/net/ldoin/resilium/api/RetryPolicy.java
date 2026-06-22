package net.ldoin.resilium.api;

public class RetryPolicy {

    private final int maxAttempts;
    private final long delayMillis;
    private final double multiplier;
    private final long maxDelayMillis;

    public RetryPolicy(int maxAttempts) {
        this(maxAttempts, 0);
    }

    public RetryPolicy(int maxAttempts, long delayMillis) {
        this(maxAttempts, delayMillis, 1.0, delayMillis);
    }

    private RetryPolicy(int maxAttempts, long delayMillis, double multiplier, long maxDelayMillis) {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be greater than 0");
        }

        if (delayMillis < 0) {
            throw new IllegalArgumentException("delayMillis cannot be negative");
        }

        if (multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be at least 1.0");
        }

        if (maxDelayMillis < delayMillis) {
            throw new IllegalArgumentException("maxDelayMillis cannot be less than delayMillis");
        }

        this.maxAttempts = maxAttempts;
        this.delayMillis = delayMillis;
        this.multiplier = multiplier;
        this.maxDelayMillis = maxDelayMillis;
    }

    public static RetryPolicy none() {
        return new RetryPolicy(1, 0);
    }

    public static RetryPolicy fixed(int maxAttempts, long delayMillis) {
        return new RetryPolicy(maxAttempts, delayMillis);
    }

    public static RetryPolicy exponential(int maxAttempts, long initialDelayMillis, long maxDelayMillis) {
        return new RetryPolicy(maxAttempts, initialDelayMillis, 2.0, maxDelayMillis);
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public long getDelayMillis() {
        return delayMillis;
    }

    public long getDelayMillis(int nextAttempt) {
        if (nextAttempt <= 2 || delayMillis == 0 || multiplier == 1.0) {
            return delayMillis;
        }

        double calculated = delayMillis * Math.pow(multiplier, nextAttempt - 2);
        return Math.min(maxDelayMillis, calculated >= Long.MAX_VALUE ? Long.MAX_VALUE : (long) calculated);
    }

    public double getMultiplier() {
        return multiplier;
    }

    public long getMaxDelayMillis() {
        return maxDelayMillis;
    }
}