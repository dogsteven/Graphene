# Graphene.Core.Execution Terminology Handbook

This handbook defines terms and naming conventions specific to `Graphene.Core.Execution`. For Graphene-wide domain definitions, see the [Graphene Terminology Handbook](../../../../docs/terminology.md).

## 1. Core Components & Abstractions

- **Workflow Run Executor (`WorkflowRunExecutor`):** The in-memory execution coordinator for a single run, handling replay, live advancement, notification application, and pending execution event buffering.
- **Workflow Driver (`IWorkflowDriver`):** A stateful, step-driven execution driver for a single run that advances workflow logic, handles signals, evaluates wait conditions, and exposes the final run output.
- **Driver Command (`IDriverCommand`):** An orchestration command emitted by `IWorkflowDriver` during advancement (`InvokeActionDriverCommand` or `WaitDriverCommand`).
- **Command Outcome:** The serialized value produced by a completed driver command (an action's output or a wait's resolution) and passed back to `IWorkflowDriver` on the next step.
- **Execution Environment (`IExecutionEnvironment`):** The abstraction for external side-effecting operations performed for a run (action invocation and wait timeout registration).
- **Value Serializer (`IValueSerializer`):** The serializer used to encode engine-produced values into bytes.

## 2. State, Counters & Lifecycle

- **Executor Phase (`ExecutorPhase`):** The volatile lifecycle state of a `WorkflowRunExecutor` (`Replaying`, `Ready`, `Faulted`, `ShutDown`), distinct from `RunExecutionStatus`.
- **Run Execution Status (`RunExecutionStatus`):** The execution state of the run observed inside the executor (`Running`, `Completed`).
- **Progression (`Progression`):** A logical counter of completed driver commands for a run, used to correlate `WaitTimeoutNotification` triggers with the wait that registered them.
- **Advancement:** A single forward orchestration step (action invocation, wait execution, or run completion).
- **Pending Execution Events (`PendingExecutionEvents`):** Uncommitted execution events buffered in memory by the executor.

## 3. Project Naming Conventions

- **`Phase` vs. `Status`:** Use `Phase` (`ExecutorPhase`) for executor lifecycle states; use `Status` (`RunExecutionStatus`, `Run*Status`) for run state and operation outcome classifications.
- **`Run*` prefix:** Use the `Run` prefix on run-level statuses and results (`RunExecutionStatus`, `RunReplayStatus` / `RunReplayResult`, `RunAdvancementStatus` / `RunAdvancementResult`, `RunNotificationHandlingStatus` / `RunNotificationHandlingResult`).
- **`*Result` suffix:** Use the `Result` suffix on operation result types (`ActionInvocationResult`, `WaitTimeoutRegistrationResult`, `WorkflowDriverAdvancementResult`, `RunReplayResult`, `RunAdvancementResult`, `RunNotificationHandlingResult`).
- **`Outcome` vs. `Result`:** Reserve `outcome` for the serialized value of a completed driver command; use `*Result` for structured operation return types.
