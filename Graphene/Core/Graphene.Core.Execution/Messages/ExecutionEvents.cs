using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution.Messages;

public interface IExecutionEvent {}

public sealed class ActionInvokedExecutionEvent : IExecutionEvent
{
    public string ActionName { get; set; } = null!;
    
    public IWireValue Outcome { get; set; } = null!;
    
    public bool IsFailed { get; set; }
}

public sealed class WaitingBeganExecutionEvent : IExecutionEvent {}

public sealed class SignalHandledExecutionEvent : IExecutionEvent
{
    public string Channel { get; set; } = null!;

    public IWireValue Payload { get; set; } = null!;
}

public sealed class WaitTimeoutHandledExecutionEvent : IExecutionEvent
{
    public int Progression { get; set; }
}

public sealed class ExecutionCompletedExecutionEvent : IExecutionEvent {}

public sealed class ExecutionFailedUnexpectedlyExecutionEvent : IExecutionEvent
{
    public string FailureMessage { get; set; } = null!;
}

public sealed class ExecutionFailedByActionInvocationExecutionEvent : IExecutionEvent
{
    public string ActionName { get; set; } = null!;
    
    public IWireValue Failure { get; set; } = null!;
}