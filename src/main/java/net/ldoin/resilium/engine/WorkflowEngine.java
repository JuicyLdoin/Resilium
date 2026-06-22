package net.ldoin.resilium.engine;

import net.ldoin.resilium.api.Workflow;
import net.ldoin.resilium.api.WorkflowContext;
import net.ldoin.resilium.api.WorkflowListener;
import net.ldoin.resilium.execution.WorkflowExecutor;
import net.ldoin.resilium.storage.WorkflowDefinitionResolver;
import net.ldoin.resilium.storage.WorkflowStorage;
import net.ldoin.resilium.storage.provider.RuntimeStorageProvider;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

public class WorkflowEngine implements AutoCloseable {

    private static final System.Logger LOGGER = System.getLogger(WorkflowEngine.class.getName());
    private static final long DEFAULT_POLL_INTERVAL_MILLIS = 1_000;
    private static final int DEFAULT_RECOVERY_BATCH_SIZE = 32;

    private final WorkflowExecutor executor;
    private final WorkflowStorage storage;
    private final List<WorkflowListener> listeners;
    private final Map<String, ActiveExecution> activeExecutions;
    private final ScheduledExecutorService maintenanceExecutor;
    private final ExecutorService recoveryExecutor;
    private final String ownerId;
    private final long leaseMillis;
    private final boolean ownsMaintenanceExecutor;
    private final boolean ownsRecoveryExecutor;
    private final AtomicBoolean schedulerStarted = new AtomicBoolean();
    private final AtomicBoolean scanInProgress = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private ScheduledFuture<?> heartbeatTask;
    private ScheduledFuture<?> recoveryTask;

    public WorkflowEngine() {
        this(new WorkflowStorage(new RuntimeStorageProvider()));
    }

    public WorkflowEngine(WorkflowStorage storage) {
        this(storage, List.of());
    }

    public WorkflowEngine(WorkflowStorage storage, List<WorkflowListener> listeners) {
        this(storage, listeners, null);
    }

    public WorkflowEngine(WorkflowStorage storage, List<WorkflowListener> listeners, ExecutorService stepExecutor) {
        this(storage, listeners, stepExecutor, stepExecutor == null,
                "engine-" + UUID.randomUUID(), TimeUnit.MINUTES.toMillis(5),
                null, true, null, true, null, true);
    }

    public WorkflowEngine(WorkflowStorage storage, List<WorkflowListener> listeners, ExecutorService stepExecutor,
                          boolean ownsStepExecutor, String ownerId, long leaseMillis,
                          ScheduledExecutorService maintenanceExecutor, boolean ownsMaintenanceExecutor) {
        this(storage, listeners, stepExecutor, ownsStepExecutor, ownerId, leaseMillis,
                maintenanceExecutor, ownsMaintenanceExecutor, null, true, null, true);
    }

    public WorkflowEngine(WorkflowStorage storage, List<WorkflowListener> listeners, ExecutorService stepExecutor,
                          boolean ownsStepExecutor, String ownerId, long leaseMillis,
                          ScheduledExecutorService maintenanceExecutor, boolean ownsMaintenanceExecutor,
                          ExecutorService coordinationExecutor, boolean ownsCoordinationExecutor,
                          ExecutorService recoveryExecutor, boolean ownsRecoveryExecutor) {
        this.storage = Objects.requireNonNull(storage, "Storage cannot be null");
        this.listeners = List.copyOf(Objects.requireNonNull(listeners, "Listeners cannot be null"));
        this.activeExecutions = new ConcurrentHashMap<>();
        this.ownerId = Objects.requireNonNull(ownerId, "Owner id cannot be null");
        this.leaseMillis = leaseMillis;
        this.maintenanceExecutor = maintenanceExecutor == null ? Executors.newSingleThreadScheduledExecutor() : maintenanceExecutor;
        this.ownsMaintenanceExecutor = maintenanceExecutor == null || ownsMaintenanceExecutor;
        this.recoveryExecutor = recoveryExecutor == null ? Executors.newCachedThreadPool() : recoveryExecutor;
        this.ownsRecoveryExecutor = recoveryExecutor == null || ownsRecoveryExecutor;
        this.executor = new WorkflowExecutor(
                this, stepExecutor, coordinationExecutor, ownsStepExecutor, ownsCoordinationExecutor
        );
        startClaimHeartbeat();
    }

    public WorkflowStorage getStorage() {
        return storage;
    }

    public List<WorkflowListener> getListeners() {
        return listeners;
    }

    public void execute(Workflow workflow) {
        ensureOpen();
        WorkflowContext context = new WorkflowContext(workflow);
        storage.create(workflow);
        if (!storage.claim(workflow.getId(), ownerId, leaseMillis)) {
            throw new IllegalStateException("Workflow is already claimed by another owner: " + workflow.getId());
        }

        synchronized (workflow) {
            workflow.getMetadata()
                    .setClaimedBy(ownerId)
                    .setClaimExpiresAt(Instant.now().plusMillis(leaseMillis))
                    .incrementVersion();
        }

        executeExisting(workflow, context);
    }

    public void start() {
        ensureOpen();
        List<Workflow> restored = storage.restoreUncompleted();
        for (Workflow workflow : restored) {
            executeExisting(workflow, new WorkflowContext(workflow));
        }
    }

    public void start(WorkflowDefinitionResolver resolver) {
        start(resolver, DEFAULT_POLL_INTERVAL_MILLIS, DEFAULT_RECOVERY_BATCH_SIZE);
    }

    public void start(WorkflowDefinitionResolver resolver, long pollIntervalMillis, int recoveryBatchSize) {
        ensureOpen();
        recoverDueSynchronously(resolver, recoveryBatchSize);
        startScheduler(resolver, pollIntervalMillis, recoveryBatchSize);
    }

    public void startScheduler(WorkflowDefinitionResolver resolver, long pollIntervalMillis, int recoveryBatchSize) {
        ensureOpen();
        Objects.requireNonNull(resolver, "Definition resolver cannot be null");
        if (pollIntervalMillis <= 0 || recoveryBatchSize <= 0) {
            throw new IllegalArgumentException("Poll interval and recovery batch size must be greater than 0");
        }

        if (!schedulerStarted.compareAndSet(false, true)) {
            return;
        }

        recoveryTask = maintenanceExecutor.scheduleWithFixedDelay(
                () -> scheduleRecoveryScan(resolver, recoveryBatchSize),
                pollIntervalMillis,
                pollIntervalMillis,
                TimeUnit.MILLISECONDS
        );
    }

    public boolean cancel(String workflowId) {
        if (closed.get()) {
            return false;
        }

        return cancelActive(workflowId);
    }

    private boolean cancelActive(String workflowId) {
        ActiveExecution activeExecution = activeExecutions.get(workflowId);
        if (activeExecution == null) {
            return false;
        }

        activeExecution.context().requestCancellation();
        for (Future<?> runningStep : Set.copyOf(activeExecution.runningSteps())) {
            runningStep.cancel(true);
        }

        return true;
    }

    public boolean cancel(Workflow workflow) {
        if (closed.get()) {
            return false;
        }

        if (cancel(workflow.getId())) {
            return true;
        }

        if (workflow.getMetadata().getState() != null && workflow.getMetadata().getState().isTerminal()) {
            return false;
        }

        if (!storage.claim(workflow.getId(), ownerId, leaseMillis)) {
            return false;
        }

        synchronized (workflow) {
            workflow.getMetadata()
                    .setClaimedBy(ownerId)
                    .setClaimExpiresAt(Instant.now().plusMillis(leaseMillis))
                    .incrementVersion();
        }

        WorkflowContext context = new WorkflowContext(workflow);
        context.requestCancellation();
        executeExisting(workflow, context);
        return true;
    }

    public void stop() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }

        if (recoveryTask != null) {
            recoveryTask.cancel(false);
        }

        if (heartbeatTask != null) {
            heartbeatTask.cancel(false);
        }

        for (String workflowId : List.copyOf(activeExecutions.keySet())) {
            cancelActive(workflowId);
        }

        executor.shutdown();
        if (ownsRecoveryExecutor) {
            recoveryExecutor.shutdownNow();
        }

        if (ownsMaintenanceExecutor) {
            maintenanceExecutor.shutdownNow();
        }
    }

    public boolean isRunning(String workflowId) {
        return activeExecutions.containsKey(workflowId);
    }

    @Override
    public void close() {
        stop();
    }

    public void trackRunningStep(String workflowId, Future<?> future) {
        ActiveExecution activeExecution = activeExecutions.get(workflowId);
        if (activeExecution != null) {
            activeExecution.runningSteps().add(future);
        }
    }

    public void clearRunningStep(String workflowId, Future<?> future) {
        ActiveExecution activeExecution = activeExecutions.get(workflowId);
        if (activeExecution != null) {
            activeExecution.runningSteps().remove(future);
        }
    }

    public void notifyListeners(String event, Consumer<WorkflowListener> notification) {
        for (WorkflowListener listener : listeners) {
            try {
                notification.accept(listener);
            } catch (RuntimeException exception) {
                LOGGER.log(System.Logger.Level.WARNING,
                        "Workflow listener failed during " + event + ": " + listener.getClass().getName(), exception);
            }
        }
    }

    private void recoverDueSynchronously(WorkflowDefinitionResolver resolver, int recoveryBatchSize) {
        List<Workflow> restored = storage.claimDueUncompleted(
                resolver, ownerId, leaseMillis, Instant.now(), recoveryBatchSize
        );
        for (Workflow workflow : restored) {
            executeExisting(workflow, new WorkflowContext(workflow));
        }
    }

    private void scheduleRecoveryScan(WorkflowDefinitionResolver resolver, int recoveryBatchSize) {
        if (closed.get()) {
            return;
        }

        if (!scanInProgress.compareAndSet(false, true)) {
            return;
        }

        try {
            recoveryExecutor.execute(() -> {
                try {
                    List<Workflow> restored = storage.claimDueUncompleted(
                            resolver, ownerId, leaseMillis, Instant.now(), recoveryBatchSize
                    );
                    for (Workflow workflow : restored) {
                        try {
                            recoveryExecutor.execute(() -> executeRecovered(workflow));
                        } catch (RuntimeException exception) {
                            storage.releaseClaim(workflow.getId(), ownerId);
                            LOGGER.log(System.Logger.Level.ERROR,
                                    "Failed to schedule recovered workflow " + workflow.getId(), exception);
                        }
                    }
                } finally {
                    scanInProgress.set(false);
                }
            });
        } catch (RuntimeException exception) {
            scanInProgress.set(false);
            LOGGER.log(System.Logger.Level.ERROR, "Failed to schedule workflow recovery scan", exception);
        }
    }

    private void executeExisting(Workflow workflow, WorkflowContext context) {
        ActiveExecution activeExecution = new ActiveExecution(context);
        if (activeExecutions.putIfAbsent(workflow.getId(), activeExecution) != null) {
            return;
        }

        try {
            executor.execute(workflow, context);
            synchronized (workflow) {
                storage.update(workflow);
            }
        } finally {
            synchronized (workflow) {
                storage.releaseClaim(workflow.getId(), ownerId);
                workflow.getMetadata()
                        .setClaimedBy(null)
                        .setClaimExpiresAt(null)
                        .incrementVersion();
            }

            activeExecutions.remove(workflow.getId(), activeExecution);
        }
    }

    private void executeRecovered(Workflow workflow) {
        if (closed.get()) {
            storage.releaseClaim(workflow.getId(), ownerId);
            return;
        }

        try {
            executeExisting(workflow, new WorkflowContext(workflow));
        } catch (RuntimeException exception) {
            LOGGER.log(System.Logger.Level.ERROR, "Failed to recover workflow " + workflow.getId(), exception);
        }
    }

    private void startClaimHeartbeat() {
        long renewEveryMillis = Math.max(1_000, leaseMillis / 2);
        heartbeatTask = maintenanceExecutor.scheduleAtFixedRate(() -> {
            Instant now = Instant.now();
            for (Map.Entry<String, ActiveExecution> entry : Map.copyOf(activeExecutions).entrySet()) {
                Workflow workflow = entry.getValue().context().getWorkflow();
                synchronized (workflow) {
                    if (storage.renewClaim(entry.getKey(), ownerId, leaseMillis)) {
                        workflow.getMetadata()
                                .setClaimedBy(ownerId)
                                .setClaimExpiresAt(now.plusMillis(leaseMillis))
                                .incrementVersion();
                    }
                }
            }
        }, renewEveryMillis, renewEveryMillis, TimeUnit.MILLISECONDS);
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("Workflow engine is closed");
        }
    }

    private record ActiveExecution(WorkflowContext context, Set<Future<?>> runningSteps) {

        private ActiveExecution(WorkflowContext context) {
            this(context, ConcurrentHashMap.newKeySet());
        }
    }
}