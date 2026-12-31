using Graphene.Core.Execution;
using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Worker.Abstractions;

public interface IWorkflowRunStore
{
    Task<WorkflowRunExecutionInfo?> RetrieveExecutionInfo(Guid runId, CancellationToken cancellationToken);
    IAsyncEnumerable<IExecutionEvent> RetrieveExecutionHistory(Guid runId, CancellationToken cancellationToken);

    Task<WorkflowRunTaskSlotInfo?> RetrieveTaskSlotInfo(Guid runId, CancellationToken cancellationToken);

    Task<bool> CommitSuccessful(Guid runId, int version, SuccessfulCommitPayload payload, CancellationToken cancellationToken);
    Task<bool> CommitSuspended(Guid runId, int version, SuspendedCommitPayload payload, CancellationToken cancellationToken);
    Task<bool> CommitDrifted(Guid runId, int version, DriftedCommitPayload payload, CancellationToken cancellationToken);
}

public sealed class WorkflowRunExecutionInfo
{
    public required int Version { get; set; }

    public required Guid? ParentRunId { get; set; }

    public required Guid BlueprintId { get; set; }

    public required byte[] Input { get; set; }

    public required int ExecutionHistoryLength { get; set; }
}

public sealed class WorkflowRunTaskSlotInfo
{
    public required int Version { get; set; }

    public required int MaxAdvancements { get; set; }

    public required int DoneAdvancements { get; set; }
}

public sealed class SuccessfulCommitPayload
{
    public required IReadOnlyList<IExecutionEvent> PendingExecutionEvents { get; set; }

    public required bool IsWaiting { get; set; }

    public required RunExecutionStatus ExecutionStatus { get; set; }

    public required int InboxCursor { get; set; }

    public required byte[]? Result { get; set; }

    public required string? FailureMessage { get; set; }
}

public sealed class SuspendedCommitPayload
{
    public required IReadOnlyList<IExecutionEvent> PendingExecutionEvents { get; set; }

    public required int DoneAdvancements { get; set; }

    public required string TransientFailure { get; set; }
}

public sealed class DriftedCommitPayload
{
    public required int Progression { get; set; }

    public required string Message { get; set; }
}