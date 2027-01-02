# Graphene Terminology Handbook

This handbook defines Graphene-wide domain terms, failure categories, and naming conventions shared across the repository. Project-specific concepts belong in each project's own `docs/terminology.md`.

## 1. Core Domain Entities

- **Workflow Blueprint (Blueprint):** A reusable orchestration definition (identified by `BlueprintId`). It defines workflow logic and is not an execution.
- **Workflow Run (Run):** One concrete execution of a workflow blueprint for a specific input, identified by `RunId` (with optional `ParentRunId`), with its own execution history, notification inbox, and eventual output.

## 2. Execution Concepts

- **Action:** An external side-effecting operation invoked on behalf of a run.
- **Wait:** Pausing a run until a condition is satisfied or an optional timeout elapses.
- **Signal:** An external asynchronous event delivered to a run on a named channel.
- **Notification & Notification Inbox:** Asynchronous events (signals and wait timeout triggers) buffered for a run. `InboxCursor` tracks the count of inbox notifications already consumed into execution history.
- **Execution Event & Execution History:** Records of completed orchestration steps and consumed notifications forming a run's history log.
- **Replay & Drift:** Re-executing a run from its recorded execution history to reconstruct volatile state. **Drift** is divergence between replay execution and recorded history.

## 3. Failure Categories

- **Business Failure:** An expected domain error handled within normal orchestration flow.
- **Environmental Transient Failure:** A temporary failure originating from the external environment, unrelated to internal execution state integrity.
- **Internal Technical Failure (Fault):** An unexpected internal error (such as a driver exception or serialization bug) where internal execution state may be compromised.

## 4. Repository-Wide Naming Conventions

- **`Blueprint` vs. `Run`:** Use `Blueprint` (`Workflow Blueprint`) for the orchestration definition; use `Run` (`Workflow Run`) for a single execution.
- **Failure terms:** Use `TransientFailure` / `TransientlyFailed` for temporary external failures, `Fault` / `Faulted` for internal technical failures, and `Drift` / `Drifted` for replay divergence.
