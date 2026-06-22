# Resilium

Resilium is an embeddable Java workflow engine for applications that need durable step execution, dependency-aware orchestration, retries, timeouts, cancellation, and recovery after restart.

## Features

- Register workflows as explicit classes
- Build workflows with `WorkflowBuilder`
- Run many instances of the same workflow definition safely
- Execute independent steps in parallel when needed
- Schedule steps for an exact date or derive the date from workflow data
- Suspend long-running workflows without holding application threads
- Express dependencies by expected step state and result
- Store durable key/value workflow data between steps
- Retry flaky steps with configurable delay
- Use fixed or exponential retry backoff without blocking worker threads
- Apply per-step timeouts
- Cancel running workflows
- Query workflow status by run id
- Protect persisted state with optimistic locking and workflow versioning
- Persist execution state in runtime memory, H2, or SQLite
- Resume unfinished workflows from registered definitions
- Continuously wake due workflows in configurable recovery batches
- Protect recovery with workflow claim/lease ownership
- Configure async, step, and maintenance executors explicitly
- Execute caller-provided run ids idempotently
- Reject invalid graphs with duplicate or cyclic dependencies
- Observe execution through listeners, logging, and snapshots

## Quick Start

```java
import net.ldoin.resilium.Resilium;
import net.ldoin.resilium.api.LoggingWorkflowListener;
import net.ldoin.resilium.api.StepResult;
import net.ldoin.resilium.api.WorkflowBuilder;
import net.ldoin.resilium.api.WorkflowFailureStrategy;

Resilium resilium = Resilium.builder()
        .listener(new LoggingWorkflowListener())
        .register("order-import", () -> WorkflowBuilder.builder("order-import")
                .onError(WorkflowFailureStrategy.SKIP_REMAINING)
                .step("download", context -> StepResult.SUCCESS)
                .timeoutMillis(5_000)
                .next()
                .step("transform", context -> StepResult.SUCCESS)
                .retry(3, 250)
                .depend("download")
                .build()
                .next()
                .step("publish", context -> StepResult.SUCCESS)
                .depend("transform")
                .build()
                .next()
                .build())
        .build();

var workflow = resilium.execute("order-import");
String runId = workflow.getId();
```

## Class-Based Workflow Definitions

For service code, bots, and restore-after-crash scenarios, the more readable option is to register workflow classes:

```java
import net.ldoin.resilium.definition.AbstractWorkflowDefinition;
import net.ldoin.resilium.definition.AbstractWorkflowStep;
import net.ldoin.resilium.definition.WorkflowTemplate;

final class PrepareReplyStep extends AbstractWorkflowStep {
    @Override
    public String getStepId() {
        return "prepare-reply";
    }

    @Override
    public StepResult execute(WorkflowContext context) {
        context.putData("final_text", context.getRequiredData("incoming_text") + "!");
        return StepResult.SUCCESS;
    }
}

final class SendReplyStep extends AbstractWorkflowStep {
    @Override
    public String getStepId() {
        return "send-reply";
    }

    @Override
    public StepResult execute(WorkflowContext context) {
        context.putData("sent_chat_id", context.getRequiredData("chat_id"));
        return StepResult.SUCCESS;
    }
}

final class TelegramReplyWorkflow extends AbstractWorkflowDefinition {
    @Override
    public String getDefinitionId() {
        return "telegram-reply";
    }

    @Override
    protected void configure(WorkflowTemplate workflow) {
        workflow.step(new PrepareReplyStep()).next()
                .step(new SendReplyStep())
                .dependsOn(PrepareReplyStep.class)
                .next();
    }
}

Resilium resilium = Resilium.builder()
        .register(new TelegramReplyWorkflow())
        .build();

var workflow = resilium.execute(
        "telegram-reply",
        new WorkflowData()
                .put("chat_id", "42")
                .put("incoming_text", "hi")
);
```

This style makes restore and maintenance easier because workflow structure and step behavior live in dedicated classes instead of one long inline builder chain.

## Parallel Branches

If a workflow has independent steps, you can opt into bounded parallel execution:

```java
Workflow workflow = WorkflowBuilder.builder("fanout")
        .parallel(4)
        .step("fetch-users", context -> StepResult.SUCCESS)
        .next()
        .step("fetch-orders", context -> StepResult.SUCCESS)
        .next()
        .step("join", context -> StepResult.SUCCESS)
        .depend("fetch-users")
        .build()
        .depend("fetch-orders")
        .build()
        .next()
        .build();
```

By default, workflows still execute sequentially with `maxParallelism = 1`.

## Scheduled Steps

An exact date is persisted with the step. The workflow moves to `SUSPENDED`, releases its database claim, and consumes no worker thread while it waits:

```java
Workflow workflow = WorkflowBuilder.builder("follow-up")
        .step("send-message", context -> StepResult.SUCCESS)
        .notBefore(Instant.parse("2026-06-27T12:00:00Z"))
        .next()
        .build();
```

You can also delay a step after all its dependencies become ready:

```java
.step("send-reminder", context -> StepResult.SUCCESS)
.delay(Duration.ofDays(5))
.depend("create-reminder")
.build()
.next()
```

For API and messenger workloads, the date can be resolved from durable workflow data. The resolver runs once when dependencies become ready, and the resulting date is persisted:

```java
.step("send", context -> StepResult.SUCCESS)
.scheduleAt(context -> Instant.parse(context.getRequiredData("send_at")))
.next()
```

`Resilium.execute(...)` starts the due-workflow scheduler for newly submitted work. Call `resilium.start()` during application startup to recover workflows that were persisted by a previous process.

Scheduler tuning:

```java
Resilium resilium = Resilium.builder()
        .schedulerPollIntervalMillis(500)
        .recoveryBatchSize(64)
        .build();
```

## Durable Retries

Retry delays are persisted as scheduled attempts rather than implemented with `Thread.sleep`, so a workflow can restart safely during backoff:

```java
.step("call-provider", context -> StepResult.SUCCESS)
.retryExponential(5, 250, 30_000)
.next()
```

Fixed retry delays remain available through `.retry(maxAttempts, delayMillis)`.

## Storage Providers

In-memory runtime storage:

```java
Resilium runtime = new Resilium();
```

H2:

```java
import net.ldoin.resilium.storage.WorkflowStorage;
import net.ldoin.resilium.storage.provider.H2StorageProvider;

Resilium h2 = Resilium.builder()
        .storage(new WorkflowStorage(new H2StorageProvider("jdbc:h2:mem:resilium;DB_CLOSE_DELAY=-1")))
        .build();
```

SQLite:

```java
import net.ldoin.resilium.storage.WorkflowStorage;
import net.ldoin.resilium.storage.provider.SqliteStorageProvider;

Resilium sqlite = Resilium.builder()
        .storage(new WorkflowStorage(new SqliteStorageProvider("jdbc:sqlite:resilium.db")))
        .ownerId("bot-node-1")
        .leaseMillis(30_000)
        .build();
```

## Resume After Restart

Register workflow definitions and call `start()` to resume unfinished executions from storage:

```java
Resilium resilium = Resilium.builder()
        .register("billing-sync", () -> WorkflowBuilder.builder("billing-sync")
                .step("collect", context -> StepResult.SUCCESS)
                .next()
                .step("push", context -> StepResult.SUCCESS)
                .depend("collect")
                .build()
                .next()
                .build())
        .build();

resilium.start();
```

When multiple app instances share one database, configure a distinct `ownerId` per instance. Resilium will claim unfinished workflows before resuming them, so two nodes do not restore the same run at the same time.

```java
Resilium worker = Resilium.builder()
        .storage(new WorkflowStorage(new SqliteStorageProvider("jdbc:sqlite:resilium.db")))
        .ownerId("worker-a")
        .leaseMillis(30_000)
        .register(new TelegramReplyWorkflow())
        .build();
```

## Runtime Configuration

For service integration, you can provide explicit executors and decide whether Resilium owns their lifecycle:

```java
import net.ldoin.resilium.api.ResiliumRuntime;

ResiliumRuntime runtime = ResiliumRuntime.builder()
        .sharedAsyncExecutor(appAsyncExecutor)
        .sharedCoordinationExecutor(workflowCoordinationExecutor)
        .sharedStepExecutor(workflowStepExecutor)
        .sharedMaintenanceExecutor(maintenanceExecutor)
        .build();

Resilium resilium = Resilium.builder()
        .runtime(runtime)
        .register(new TelegramReplyWorkflow())
        .build();
```

Use the `managed...Executor(...)` variants when Resilium should shut executors down on close. Workflow submission, parallel-branch coordination, actual step execution, and maintenance are separate roles, so bounded application pools can be configured without circular waits.

## Async Execution and Cancellation

```java
var workflow = WorkflowBuilder.builder("billing-sync")
        .runId("billing-sync-run-1")
        .step("collect", context -> StepResult.SUCCESS)
        .next()
        .build();

var future = resilium.submit(workflow);

resilium.cancel("billing-sync-run-1");

future.join();
```

Cancellation also works for suspended workflows. Pending steps are marked `SKIPPED`, and the workflow becomes `CANCELLED`.

If you need deterministic ids, provide your own run id generator:

```java
Resilium resilium = Resilium.builder()
        .runIdGenerator(definitionId -> definitionId + "-dev-run")
        .build();
```

## Workflow Data

Use the workflow context as a durable key/value bag across steps:

```java
WorkflowBuilder.builder("telegram-reply")
        .step("prepare", context -> {
            context.putData("chat_id", "42");
            context.putData("text", "Hello");
            return StepResult.SUCCESS;
        })
        .next()
        .step("send", context -> {
            String chatId = context.getRequiredData("chat_id");
            String text = context.getRequiredData("text");
            return StepResult.SUCCESS;
        })
        .depend("prepare")
        .build()
        .next()
        .build();
```

## Lookup and Status API

You can inspect a workflow later by its run id:

```java
var workflow = resilium.execute("order-import");

var loaded = resilium.find(workflow.getId()).orElseThrow();
var snapshot = resilium.findSnapshot(workflow.getId()).orElseThrow();
String json = snapshot.toJson();
```

Persisted workflows also carry a monotonically increasing version in metadata and snapshots, which helps detect stale updates when multiple processes or components touch the same run state.

Workflow states are explicit: `CREATED`, `RUNNING`, `SUSPENDED`, `COMPLETED`, `FAILED`, and `CANCELLED`. Waiting steps use `StepState.WAITING`, and both workflow and step snapshots expose `nextExecutionAt`.

## Idempotent API and Bot Requests

Use a request, update, or message id as the run id to avoid executing the same logical request twice:

```java
Workflow workflow = resilium.executeOnce(
        "handle-message",
        "telegram-update-1042",
        new WorkflowData().put("chat_id", "42")
);
```

Creation is atomic in runtime, H2, and SQLite storage. Concurrent callers receive the already persisted run.

## Observability

You can observe execution in three ways:

1. Register `WorkflowListener` implementations.
2. Use `LoggingWorkflowListener` for structured log events.
3. Export workflow state as JSON.

```java
var workflow = resilium.execute("order-import");
String json = resilium.exportJson(workflow);
```

## Public API Surface

The main embedding API is intentionally centered around:

- `Resilium`
- `WorkflowDefinition`
- `WorkflowTemplate`
- `AbstractWorkflowDefinition`
- `AbstractWorkflowStep`
- `WorkflowBuilder`
- `Workflow`
- `WorkflowContext`
- `WorkflowListener`
- `WorkflowSnapshot`
- `WorkflowData`

These are the primary types to build on when integrating Resilium into a service or application.

## Operational Notes

- `workflow.getDefinitionId()` identifies the registered workflow template.
- `workflow.getId()` is the concrete run id and is the value you should store in your API, bot session, or job table.
- `ownerId` identifies the current app instance for recovery claiming in shared storage.
- `leaseMillis` controls how long a workflow claim is reserved before another instance may recover it.
- Delayed workflows release their claim and are only considered by recovery after `nextExecutionAt`.
- Listener failures are isolated and logged; they do not fail business steps.
- Parallel step persistence is serialized per workflow to protect optimistic versions.
- JDBC workflow, step, dependency, and data updates are committed in one transaction.
- JDBC-backed storage performs explicit schema column checks during startup so H2 and SQLite migrations stay compatible.
- `Resilium` implements `AutoCloseable`, so it can be cleanly shut down together with your service.

## Build and Publication

The library targets Java 17 and builds source and Javadoc jars:

```shell
./gradlew clean test javadoc sourcesJar
```

For local experiments:

```shell
./gradlew publishToMavenLocal
```

Current development coordinates are `net.ldoin:resilium:0.1.0-SNAPSHOT`.

## Readiness

Resilium is now a credible option for experiments and small-to-medium services, bots, notification pipelines, imports, and backend API orchestration where an embedded Java library and H2/SQLite persistence are a good fit.

It is not yet positioned as a replacement for a mature distributed workflow platform in high-throughput or mission-critical environments. The largest remaining gaps are explicit workflow definition version migrations, first-class metrics/tracing integrations, broader database compatibility testing, and long-running chaos/load testing.
