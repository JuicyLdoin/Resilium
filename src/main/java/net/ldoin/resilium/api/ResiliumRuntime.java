package net.ldoin.resilium.api;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

public final class ResiliumRuntime {

    private final ExecutorService asyncExecutor;
    private final boolean closeAsyncExecutor;
    private final ExecutorService stepExecutor;
    private final boolean closeStepExecutor;
    private final ExecutorService coordinationExecutor;
    private final boolean closeCoordinationExecutor;
    private final ScheduledExecutorService maintenanceExecutor;
    private final boolean closeMaintenanceExecutor;

    private ResiliumRuntime(ExecutorService asyncExecutor, boolean closeAsyncExecutor,
                            ExecutorService stepExecutor, boolean closeStepExecutor,
                            ExecutorService coordinationExecutor, boolean closeCoordinationExecutor,
                            ScheduledExecutorService maintenanceExecutor, boolean closeMaintenanceExecutor) {
        this.asyncExecutor = Objects.requireNonNull(asyncExecutor, "Async executor cannot be null");
        this.closeAsyncExecutor = closeAsyncExecutor;
        this.stepExecutor = Objects.requireNonNull(stepExecutor, "Step executor cannot be null");
        this.closeStepExecutor = closeStepExecutor;
        this.coordinationExecutor = Objects.requireNonNull(coordinationExecutor, "Coordination executor cannot be null");
        this.closeCoordinationExecutor = closeCoordinationExecutor;
        this.maintenanceExecutor = Objects.requireNonNull(maintenanceExecutor, "Maintenance executor cannot be null");
        this.closeMaintenanceExecutor = closeMaintenanceExecutor;
    }

    public static Builder builder() {
        return new Builder();
    }

    public ExecutorService getAsyncExecutor() {
        return asyncExecutor;
    }

    public boolean isCloseAsyncExecutor() {
        return closeAsyncExecutor;
    }

    public ExecutorService getStepExecutor() {
        return stepExecutor;
    }

    public boolean isCloseStepExecutor() {
        return closeStepExecutor;
    }

    public ExecutorService getCoordinationExecutor() {
        return coordinationExecutor;
    }

    public boolean isCloseCoordinationExecutor() {
        return closeCoordinationExecutor;
    }

    public ScheduledExecutorService getMaintenanceExecutor() {
        return maintenanceExecutor;
    }

    public boolean isCloseMaintenanceExecutor() {
        return closeMaintenanceExecutor;
    }

    public static final class Builder {

        private ExecutorService asyncExecutor;
        private boolean closeAsyncExecutor = true;
        private ExecutorService stepExecutor;
        private boolean closeStepExecutor = true;
        private ExecutorService coordinationExecutor;
        private boolean closeCoordinationExecutor = true;
        private ScheduledExecutorService maintenanceExecutor;
        private boolean closeMaintenanceExecutor = true;

        public Builder sharedAsyncExecutor(ExecutorService asyncExecutor) {
            this.asyncExecutor = Objects.requireNonNull(asyncExecutor, "Async executor cannot be null");
            this.closeAsyncExecutor = false;
            return this;
        }

        public Builder managedAsyncExecutor(ExecutorService asyncExecutor) {
            this.asyncExecutor = Objects.requireNonNull(asyncExecutor, "Async executor cannot be null");
            this.closeAsyncExecutor = true;
            return this;
        }

        public Builder sharedStepExecutor(ExecutorService stepExecutor) {
            this.stepExecutor = Objects.requireNonNull(stepExecutor, "Step executor cannot be null");
            this.closeStepExecutor = false;
            return this;
        }

        public Builder managedStepExecutor(ExecutorService stepExecutor) {
            this.stepExecutor = Objects.requireNonNull(stepExecutor, "Step executor cannot be null");
            this.closeStepExecutor = true;
            return this;
        }

        public Builder sharedCoordinationExecutor(ExecutorService coordinationExecutor) {
            this.coordinationExecutor = Objects.requireNonNull(coordinationExecutor, "Coordination executor cannot be null");
            this.closeCoordinationExecutor = false;
            return this;
        }

        public Builder managedCoordinationExecutor(ExecutorService coordinationExecutor) {
            this.coordinationExecutor = Objects.requireNonNull(coordinationExecutor, "Coordination executor cannot be null");
            this.closeCoordinationExecutor = true;
            return this;
        }

        public Builder sharedMaintenanceExecutor(ScheduledExecutorService maintenanceExecutor) {
            this.maintenanceExecutor = Objects.requireNonNull(maintenanceExecutor, "Maintenance executor cannot be null");
            this.closeMaintenanceExecutor = false;
            return this;
        }

        public Builder managedMaintenanceExecutor(ScheduledExecutorService maintenanceExecutor) {
            this.maintenanceExecutor = Objects.requireNonNull(maintenanceExecutor, "Maintenance executor cannot be null");
            this.closeMaintenanceExecutor = true;
            return this;
        }

        public ResiliumRuntime build() {
            return new ResiliumRuntime(
                    asyncExecutor == null ? Executors.newCachedThreadPool() : asyncExecutor,
                    closeAsyncExecutor,
                    stepExecutor == null ? Executors.newCachedThreadPool() : stepExecutor,
                    closeStepExecutor,
                    coordinationExecutor == null ? Executors.newCachedThreadPool() : coordinationExecutor,
                    closeCoordinationExecutor,
                    maintenanceExecutor == null ? Executors.newSingleThreadScheduledExecutor() : maintenanceExecutor,
                    closeMaintenanceExecutor
            );
        }
    }
}