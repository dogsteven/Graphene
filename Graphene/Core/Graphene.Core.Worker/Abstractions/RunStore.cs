using Graphene.Core.Execution;
using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Worker.Abstractions;

public interface IWorkflowRunStore
{
    Task<WorkflowRunExecutionInfo?> RetrieveExecutionInfo(Guid runId, CancellationToken cancellationToken);
    IAsyncEnumerable<IExecutionEvent> RetrieveExecutionHistory(Guid runId, CancellationToken cancellationToken);

    Task<WorkflowRunTaskSlotInfo?> RetrieveTaskSlotInfo(Guid runId, CancellationToken cancellationToken);

    Task<bool> Commit(
        Guid runId,
        int version,
        string? concurrencyToken,
        WorkflowRunSnapshot snapshot,
        IReadOnlyList<IExecutionEvent> pendingExecutionEvents,
        CancellationToken cancellationToken);
}

public sealed class WorkflowRunExecutionInfo
{
    public required int Version { get; set; }

    public string? ConcurrencyToken { get; set; }

    public required Guid? ParentRunId { get; set; }

    public required Guid BlueprintId { get; set; }

    public required byte[] Input { get; set; }

    public required int ExecutionHistoryLength { get; set; }

    public required WorkflowRunExecutionProgress ExecutionProgress { get; set; }
}

public sealed class WorkflowRunTaskSlotInfo
{
    public required int Version { get; set; }

    public string? ConcurrencyToken { get; set; }

    public required WorkflowRunTaskSlot TaskSlot { get; set; }
}

public sealed class WorkflowRunSnapshot
{
    public required int Version { get; set; }

    public required Guid? ParentRunId { get; set; }

    public required Guid BlueprintId { get; set; }

    public required byte[] Input { get; set; }

    public required int ExecutionHistoryLength { get; set; }

    public required WorkflowRunExecutionProgress? ExecutionProgress { get; set; }

    public required WorkflowRunTaskSlot? TaskSlot { get; set; }

    public required WorkflowRunSuspensionInfo? Suspension { get; set; }

    public required WorkflowRunDriftInfo? Drift { get; set; }
}

public sealed class WorkflowRunExecutionProgress
{
    public required bool IsWaiting { get; set; }

    public required RunExecutionStatus ExecutionStatus { get; set; }

    public required int InboxCursor { get; set; }

    public required byte[]? Result { get; set; }
}

public enum WorkflowRunTaskSlotStage
{
    Advancement,
    NotificationHandling
}

public sealed class WorkflowRunTaskSlot
{
    public required WorkflowRunTaskSlotStage Stage { get; set; }

    public int? MaxAdvancements { get; set; }

    /// <summary>
    /// Total advancements completed so far for this task slot. Stores must persist this absolute value as given rather than incrementing any prior value.
    /// </summary>
    public int? AdvancedCount { get; set; }
}

public enum WorkflowRunSuspensionReason
{
    TransientFailure,
    Fault
}

public enum WorkflowRunFaultStage
{
    Replay,
    Advancement,
    NotificationHandling
}

public sealed class WorkflowRunSuspensionInfo
{
    public required WorkflowRunSuspensionReason Reason { get; set; }

    public string? TransientFailure { get; set; }

    public WorkflowRunFaultInfo? Fault { get; set; }
}

public sealed class WorkflowRunFaultInfo
{
    public required WorkflowRunFaultStage Stage { get; set; }

    public required int Progression { get; set; }

    public required int InboxCursor { get; set; }

    public required string Message { get; set; }

    public required string ExceptionDetails { get; set; }
}

public sealed class WorkflowRunDriftInfo
{
    public required int Progression { get; set; }

    public required string Message { get; set; }
}
