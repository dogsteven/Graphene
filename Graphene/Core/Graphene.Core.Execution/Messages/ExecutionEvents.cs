using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution.Messages;

public interface IGrapheneExecutionEvent {}

public sealed class GrapheneActionInvokedExecutionEvent : IGrapheneExecutionEvent
{
    public string ActionName { get; set; } = null!;
    
    public IWireValue Outcome { get; set; } = null!;
    
    public bool IsFailed { get; set; }
}

public sealed class GrapheneWaitingBeganExecutionEvent : IGrapheneExecutionEvent {}

public sealed class GrapheneSignalHandledExecutionEvent : IGrapheneExecutionEvent
{
    public string Channel { get; set; } = null!;

    public IWireValue Payload { get; set; } = null!;
}

public sealed class GrapheneWaitTimeoutHandledExecutionEvent : IGrapheneExecutionEvent
{
    public int Progression { get; set; }
}

public sealed class GrapheneExecutionCompletedExecutionEvent : IGrapheneExecutionEvent {}

public sealed class GrapheneExecutionFailedUnexpectedlyExecutionEvent : IGrapheneExecutionEvent
{
    public string FailureMessage { get; set; } = null!;
}

public sealed class GrapheneExecutionFailedByActionInvocationExecutionEvent : IGrapheneExecutionEvent
{
    public string ActionName { get; set; } = null!;
    
    public IWireValue Failure { get; set; } = null!;
}