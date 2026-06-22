package net.ldoin.resilium;

import net.ldoin.resilium.api.Workflow;
import net.ldoin.resilium.api.WorkflowData;
import net.ldoin.resilium.api.WorkflowListener;
import net.ldoin.resilium.api.WorkflowSnapshot;
import net.ldoin.resilium.api.ResiliumRuntime;
import net.ldoin.resilium.definition.WorkflowDefinition;
import net.ldoin.resilium.engine.WorkflowEngine;
import net.ldoin.resilium.storage.WorkflowStorage;
import net.ldoin.resilium.storage.WorkflowStorageProvider;
import net.ldoin.resilium.storage.provider.RuntimeStorageProvider;
import net.ldoin.resilium.storage.exception.WorkflowAlreadyExistsException;
import net.ldoin.resilium.storage.support.WorkflowStorageSupport;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;
import java.util.function.Supplier;

public class Resilium implements AutoCloseable {

    private final WorkflowEngine engine;
    private final Map<String, Supplier<Workflow>> workflowDefinitions;
    private final ExecutorService asyncExecutor;
    private final Function<String, String> runIdGenerator;
    private final boolean ownsAsyncExecutor;
    private final long schedulerPollIntervalMillis;
    private final int recoveryBatchSize;

    public Resilium() {
        this(new WorkflowStorage(new RuntimeStorageProvider()), Map.of(), List.of(), ResiliumRuntime.builder().build(),
                definitionId -> definitionId + "-" + UUID.randomUUID(),
                "resilium-" + UUID.randomUUID(), TimeUnit.MINUTES.toMillis(5),
                1_000, 32);
    }

    private Resilium(WorkflowStorage storage, Map<String, Supplier<Workflow>> workflowDefinitions,
                     List<WorkflowListener> listeners, ResiliumRuntime runtime, Function<String, String> runIdGenerator,
                     String ownerId, long leaseMillis, long schedulerPollIntervalMillis, int recoveryBatchSize) {
        ResiliumRuntime resolvedRuntime = Objects.requireNonNull(runtime, "Runtime cannot be null");
        this.engine = new WorkflowEngine(
                Objects.requireNonNull(storage, "Storage cannot be null"),
                listeners,
                resolvedRuntime.getStepExecutor(),
                resolvedRuntime.isCloseStepExecutor(),
                ownerId,
                leaseMillis,
                resolvedRuntime.getMaintenanceExecutor(),
                resolvedRuntime.isCloseMaintenanceExecutor(),
                resolvedRuntime.getCoordinationExecutor(),
                resolvedRuntime.isCloseCoordinationExecutor(),
                resolvedRuntime.getAsyncExecutor(),
                false
        );
        this.workflowDefinitions = new ConcurrentHashMap<>(Objects.requireNonNull(workflowDefinitions, "Workflow definitions cannot be null"));
        this.asyncExecutor = resolvedRuntime.getAsyncExecutor();
        this.runIdGenerator = Objects.requireNonNull(runIdGenerator, "Run ID generator cannot be null");
        this.ownsAsyncExecutor = resolvedRuntime.isCloseAsyncExecutor();
        this.schedulerPollIntervalMillis = schedulerPollIntervalMillis;
        this.recoveryBatchSize = recoveryBatchSize;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Resilium register(String workflowId, Supplier<Workflow> workflowFactory) {
        Objects.requireNonNull(workflowId, "Workflow id cannot be null");
        Objects.requireNonNull(workflowFactory, "Workflow factory cannot be null");

        workflowDefinitions.put(workflowId, workflowFactory);
        return this;
    }

    public Resilium register(Workflow workflow) {
        Workflow definition = WorkflowStorageSupport.copyWorkflowDefinition(workflow);
        return register(definition.getId(), () -> WorkflowStorageSupport.copyWorkflowDefinition(definition));
    }

    public Resilium register(WorkflowDefinition workflowDefinition) {
        Objects.requireNonNull(workflowDefinition, "Workflow definition cannot be null");
        return register(workflowDefinition.getDefinitionId(), workflowDefinition::describe);
    }

    public Workflow execute(String workflowId) {
        return execute(workflowId, new WorkflowData());
    }

    public Workflow execute(String workflowId, WorkflowData initialData) {
        Workflow workflow = materializeGeneratedRun(resolveRequiredWorkflow(workflowId), workflowId, initialData);
        execute(workflow);
        return workflow;
    }

    public Workflow execute(String workflowId, String runId) {
        return execute(workflowId, runId, new WorkflowData());
    }

    public Workflow execute(String workflowId, String runId, WorkflowData initialData) {
        Workflow workflow = materializeRun(resolveRequiredWorkflow(workflowId), runId, initialData);
        execute(workflow);
        return workflow;
    }

    public Workflow executeOnce(String workflowId, String runId) {
        return executeOnce(workflowId, runId, new WorkflowData());
    }

    public Workflow executeOnce(String workflowId, String runId, WorkflowData initialData) {
        Optional<Workflow> existing = find(runId);
        if (existing.isPresent()) {
            return existing.get();
        }

        try {
            return execute(workflowId, runId, initialData);
        } catch (WorkflowAlreadyExistsException exception) {
            return find(runId).orElseThrow(() -> exception);
        }
    }

    public void execute(Workflow workflow) {
        Objects.requireNonNull(workflow, "Workflow cannot be null");
        register(workflow);
        engine.execute(workflow);
        engine.startScheduler(this::resolveWorkflow, schedulerPollIntervalMillis, recoveryBatchSize);
    }

    public CompletableFuture<Workflow> submit(String workflowId) {
        return CompletableFuture.supplyAsync(() -> execute(workflowId), asyncExecutor);
    }

    public CompletableFuture<Workflow> submit(String workflowId, WorkflowData initialData) {
        return CompletableFuture.supplyAsync(() -> execute(workflowId, initialData), asyncExecutor);
    }

    public CompletableFuture<Workflow> submit(String workflowId, String runId, WorkflowData initialData) {
        return CompletableFuture.supplyAsync(() -> execute(workflowId, runId, initialData), asyncExecutor);
    }

    public CompletableFuture<Workflow> submit(Workflow workflow) {
        return CompletableFuture.supplyAsync(() -> {
            execute(workflow);
            return workflow;
        }, asyncExecutor);
    }

    public void start() {
        engine.start(this::resolveWorkflow, schedulerPollIntervalMillis, recoveryBatchSize);
    }

    public boolean cancel(String workflowId) {
        if (engine.cancel(workflowId)) {
            return true;
        }

        return find(workflowId).map(engine::cancel).orElse(false);
    }

    public boolean isRunning(String workflowId) {
        return engine.isRunning(workflowId);
    }

    public WorkflowStorage getStorage() {
        return engine.getStorage();
    }

    public WorkflowEngine getEngine() {
        return engine;
    }

    public WorkflowSnapshot snapshot(Workflow workflow) {
        return WorkflowSnapshot.from(Objects.requireNonNull(workflow, "Workflow cannot be null"));
    }

    public String exportJson(Workflow workflow) {
        return snapshot(workflow).toJson();
    }

    public Optional<Workflow> find(String workflowId) {
        return getStorage().find(workflowId, this::resolveWorkflow);
    }

    public Optional<WorkflowSnapshot> findSnapshot(String workflowId) {
        return find(workflowId).map(WorkflowSnapshot::from);
    }

    private Workflow resolveWorkflow(String workflowId) {
        Supplier<Workflow> workflowFactory = workflowDefinitions.get(workflowId);
        if (workflowFactory == null) {
            return null;
        }

        Workflow workflow = Objects.requireNonNull(workflowFactory.get(), "Workflow factory returned null for id: " + workflowId);
        if (!workflowId.equals(workflow.getDefinitionId())) {
            throw new IllegalStateException("Workflow factory returned workflow definition id '" + workflow.getDefinitionId() + "' for registered id '" + workflowId + "'");
        }

        return workflow;
    }

    private Workflow resolveRequiredWorkflow(String workflowId) {
        Workflow workflow = resolveWorkflow(workflowId);
        if (workflow == null) {
            throw new IllegalStateException("Workflow definition is not registered: " + workflowId);
        }

        return workflow;
    }

    private Workflow materializeGeneratedRun(Workflow definition, String definitionId, WorkflowData initialData) {
        return materializeRun(definition, runIdGenerator.apply(definitionId), initialData);
    }

    private Workflow materializeRun(Workflow definition, String runId, WorkflowData initialData) {
        Workflow workflow = WorkflowStorageSupport.withRunId(definition, runId);
        workflow.getData().putAll(Objects.requireNonNull(initialData, "Initial data cannot be null").asMap());
        return workflow;
    }

    @Override
    public void close() {
        engine.close();
        if (ownsAsyncExecutor) {
            asyncExecutor.shutdownNow();
        }
    }

    public static class Builder {

        private WorkflowStorage storage = new WorkflowStorage(new RuntimeStorageProvider());
        private final Map<String, Supplier<Workflow>> workflowDefinitions = new ConcurrentHashMap<>();
        private final List<WorkflowListener> listeners = new ArrayList<>();
        private ExecutorService asyncExecutor;
        private ExecutorService stepExecutor;
        private boolean ownsStepExecutor = true;
        private ExecutorService coordinationExecutor;
        private boolean ownsCoordinationExecutor = true;
        private ScheduledExecutorService maintenanceExecutor;
        private boolean ownsAsyncExecutor = true;
        private boolean ownsMaintenanceExecutor = true;
        private ResiliumRuntime runtime;
        private Function<String, String> runIdGenerator = definitionId -> definitionId + "-" + UUID.randomUUID();
        private String ownerId = "resilium-" + UUID.randomUUID();
        private long leaseMillis = TimeUnit.MINUTES.toMillis(5);
        private long schedulerPollIntervalMillis = 1_000;
        private int recoveryBatchSize = 32;

        public Builder storage(WorkflowStorage storage) {
            this.storage = Objects.requireNonNull(storage, "Storage cannot be null");
            return this;
        }

        public Builder storageProvider(WorkflowStorageProvider provider) {
            this.storage = new WorkflowStorage(Objects.requireNonNull(provider, "Storage provider cannot be null"));
            return this;
        }

        public Builder register(String workflowId, Supplier<Workflow> workflowFactory) {
            workflowDefinitions.put(
                    Objects.requireNonNull(workflowId, "Workflow id cannot be null"),
                    Objects.requireNonNull(workflowFactory, "Workflow factory cannot be null")
            );
            return this;
        }

        public Builder register(WorkflowDefinition workflowDefinition) {
            Objects.requireNonNull(workflowDefinition, "Workflow definition cannot be null");
            workflowDefinitions.put(workflowDefinition.getDefinitionId(), workflowDefinition::describe);
            return this;
        }

        public Builder listener(WorkflowListener listener) {
            listeners.add(Objects.requireNonNull(listener, "Listener cannot be null"));
            return this;
        }

        public Builder runtime(ResiliumRuntime runtime) {
            this.runtime = Objects.requireNonNull(runtime, "Runtime cannot be null");
            return this;
        }

        public Builder asyncExecutor(Executor asyncExecutor) {
            if (!(asyncExecutor instanceof ExecutorService executorService)) {
                throw new IllegalArgumentException("Async executor must implement ExecutorService");
            }

            this.runtime = null;
            this.asyncExecutor = executorService;
            this.ownsAsyncExecutor = false;
            return this;
        }

        public Builder stepExecutor(ExecutorService stepExecutor) {
            this.runtime = null;
            this.stepExecutor = Objects.requireNonNull(stepExecutor, "Step executor cannot be null");
            this.ownsStepExecutor = false;
            return this;
        }

        public Builder coordinationExecutor(ExecutorService coordinationExecutor) {
            this.runtime = null;
            this.coordinationExecutor = Objects.requireNonNull(coordinationExecutor, "Coordination executor cannot be null");
            this.ownsCoordinationExecutor = false;
            return this;
        }

        public Builder maintenanceExecutor(ScheduledExecutorService maintenanceExecutor) {
            this.runtime = null;
            this.maintenanceExecutor = Objects.requireNonNull(maintenanceExecutor, "Maintenance executor cannot be null");
            this.ownsMaintenanceExecutor = false;
            return this;
        }

        public Builder runIdGenerator(Function<String, String> runIdGenerator) {
            this.runIdGenerator = Objects.requireNonNull(runIdGenerator, "Run ID generator cannot be null");
            return this;
        }

        public Builder ownerId(String ownerId) {
            this.ownerId = Objects.requireNonNull(ownerId, "Owner id cannot be null");
            return this;
        }

        public Builder leaseMillis(long leaseMillis) {
            if (leaseMillis <= 0) {
                throw new IllegalArgumentException("leaseMillis must be greater than 0");
            }

            this.leaseMillis = leaseMillis;
            return this;
        }

        public Builder schedulerPollIntervalMillis(long schedulerPollIntervalMillis) {
            if (schedulerPollIntervalMillis <= 0) {
                throw new IllegalArgumentException("schedulerPollIntervalMillis must be greater than 0");
            }

            this.schedulerPollIntervalMillis = schedulerPollIntervalMillis;
            return this;
        }

        public Builder recoveryBatchSize(int recoveryBatchSize) {
            if (recoveryBatchSize <= 0) {
                throw new IllegalArgumentException("recoveryBatchSize must be greater than 0");
            }

            this.recoveryBatchSize = recoveryBatchSize;
            return this;
        }

        public Builder register(Workflow workflow) {
            Workflow definition = WorkflowStorageSupport.copyWorkflowDefinition(workflow);
            workflowDefinitions.put(definition.getId(), () -> WorkflowStorageSupport.copyWorkflowDefinition(definition));
            return this;
        }

        public Resilium build() {
            ResiliumRuntime resolvedRuntime = runtime != null ? runtime : createRuntime();
            return new Resilium(
                    storage,
                    workflowDefinitions,
                    listeners,
                    resolvedRuntime,
                    runIdGenerator,
                    ownerId,
                    leaseMillis,
                    schedulerPollIntervalMillis,
                    recoveryBatchSize
            );
        }

        private ResiliumRuntime createRuntime() {
            ResiliumRuntime.Builder runtimeBuilder = ResiliumRuntime.builder();
            if (asyncExecutor != null) {
                if (ownsAsyncExecutor) {
                    runtimeBuilder.managedAsyncExecutor(asyncExecutor);
                } else {
                    runtimeBuilder.sharedAsyncExecutor(asyncExecutor);
                }
            }

            if (stepExecutor != null) {
                if (ownsStepExecutor) {
                    runtimeBuilder.managedStepExecutor(stepExecutor);
                } else {
                    runtimeBuilder.sharedStepExecutor(stepExecutor);
                }
            }

            if (coordinationExecutor != null) {
                if (ownsCoordinationExecutor) {
                    runtimeBuilder.managedCoordinationExecutor(coordinationExecutor);
                } else {
                    runtimeBuilder.sharedCoordinationExecutor(coordinationExecutor);
                }
            }

            if (maintenanceExecutor != null) {
                if (ownsMaintenanceExecutor) {
                    runtimeBuilder.managedMaintenanceExecutor(maintenanceExecutor);
                } else {
                    runtimeBuilder.sharedMaintenanceExecutor(maintenanceExecutor);
                }
            }

            return runtimeBuilder.build();
        }
    }
}