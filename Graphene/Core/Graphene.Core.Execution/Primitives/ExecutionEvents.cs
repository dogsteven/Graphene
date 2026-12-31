namespace Graphene.Core.Execution.Primitives;

/// <summary>
/// Marker interface for immutable execution history events emitted by <see cref="WorkflowRunExecutor"/>.
/// </summary>
public interface IExecutionEvent;

public sealed class ActionInvokedExecutionEvent : IExecutionEvent
{
    public required string ActionName { get; set; }

    public required byte[] Outcome { get; set; }

    public uint Checksum { get; set; }
}

public sealed class WaitExecutedExecutionEvent : IExecutionEvent
{
    public bool DidWait { get; set; }

    public double? TimeoutInSeconds { get; set; }
}

public sealed class SignalHandledExecutionEvent : IExecutionEvent
{
    public required string Channel { get; set; }

    public required byte[] Payload { get; set; }
}

public sealed class WaitTimeoutHandledExecutionEvent : IExecutionEvent
{
    public int Progression { get; set; }
}

public sealed class ExecutionCompletedExecutionEvent : IExecutionEvent;

public sealed class ExecutionFailedExecutionEvent : IExecutionEvent
{
    public required string FailureMessage { get; set; }
}