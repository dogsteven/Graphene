namespace Graphene.Core.Execution.Messages;

public interface IExecutionEvent {}

public sealed class ActionInvokedExecutionEvent : IExecutionEvent
{
    public string ActionName { get; set; } = null!;
    
    public byte[] Outcome { get; set; } = null!;
    
    public uint Checksum { get; set; }
}

public sealed class WaitExecutedExecutionEvent : IExecutionEvent
{
    public bool DidWait { get; set; }

    public double? TimeoutInSeconds { get; set; }
}

public sealed class SignalHandledExecutionEvent : IExecutionEvent
{
    public string Channel { get; set; } = null!;

    public byte[] Payload { get; set; } = null!;
}

public sealed class WaitTimeoutHandledExecutionEvent : IExecutionEvent
{
    public int Progression { get; set; }
}

public sealed class ExecutionCompletedExecutionEvent : IExecutionEvent {}

public sealed class ExecutionFailedExecutionEvent : IExecutionEvent
{
    public string FailureMessage { get; set; } = null!;
}