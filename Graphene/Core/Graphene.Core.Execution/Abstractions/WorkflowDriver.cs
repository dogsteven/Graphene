using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution.Abstractions;

public interface IGrapheneWorkflowDriver
{
    Task<GrapheneWorkflowDriverAdvancement> AdvanceAsync(IWireValue outcome, bool isFailed);
    Task InvokeSignalHandlerAsync(string channel, IWireValue payload);
    Task<bool> EvaluateWaitConditionAsync();
    Task<IWireValue> GetResultAsync();

    Task InterruptAsync();
}

public readonly struct GrapheneWorkflowDriverAdvancement
{
    public readonly AdvancementType Type;
    
    public readonly IGrapheneDriverCommand Command;

    public readonly Exception Failure;

    private GrapheneWorkflowDriverAdvancement(AdvancementType type, IGrapheneDriverCommand command, Exception failure)
    {
        Type = type;
        Command = command;
        Failure = failure;
    }

    public static GrapheneWorkflowDriverAdvancement Progressed(IGrapheneDriverCommand command)
    {
        return new GrapheneWorkflowDriverAdvancement(AdvancementType.Progressed, command, null!);
    }

    public static GrapheneWorkflowDriverAdvancement Completed()
    {
        return new GrapheneWorkflowDriverAdvancement(AdvancementType.Completed, null!, null!);
    }

    public static GrapheneWorkflowDriverAdvancement Failed(Exception failure)
    {
        return new GrapheneWorkflowDriverAdvancement(AdvancementType.Failed, null!, failure);
    }

    public static GrapheneWorkflowDriverAdvancement Interrupted()
    {
        return new GrapheneWorkflowDriverAdvancement(AdvancementType.Interrupted, null!, null!);
    }
    
    public enum AdvancementType
    {
        Progressed,
        Completed,
        Failed,
        Interrupted
    }
}
    
public interface IGrapheneDriverCommand {}

public sealed class GrapheneInvokeActionDriverCommand : IGrapheneDriverCommand
{
    public string ActionName { get; set; } = null!;

    public IWireValue Payload { get; set; } = null!;
        
    public bool ShouldPropagateFailure { get; set; }
}

public sealed class GrapheneWaitDriverCommand : IGrapheneDriverCommand
{
    public double? TimeoutInSeconds { get; set; } = null!;
}