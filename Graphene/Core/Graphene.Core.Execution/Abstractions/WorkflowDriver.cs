using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution.Abstractions;

public interface IWorkflowDriver
{
    Task<WorkflowDriverAdvancement> Advance(IWireValue outcome, bool isFailed);
    Task InvokeSignalHandler(string channel, IWireValue payload);
    Task<bool> EvaluateWaitCondition();
    Task<IWireValue> GetResult();

    Task ShutDown();
}

public readonly struct WorkflowDriverAdvancement
{
    public readonly AdvancementType Type;
    
    public readonly IDriverCommand Command;

    public readonly Exception Failure;

    private WorkflowDriverAdvancement(AdvancementType type, IDriverCommand command, Exception failure)
    {
        Type = type;
        Command = command;
        Failure = failure;
    }

    public static WorkflowDriverAdvancement Progressed(IDriverCommand command)
    {
        return new WorkflowDriverAdvancement(AdvancementType.Progressed, command, null!);
    }

    public static WorkflowDriverAdvancement Completed()
    {
        return new WorkflowDriverAdvancement(AdvancementType.Completed, null!, null!);
    }

    public static WorkflowDriverAdvancement Failed(Exception failure)
    {
        return new WorkflowDriverAdvancement(AdvancementType.Failed, null!, failure);
    }
    
    public enum AdvancementType
    {
        Progressed,
        Completed,
        Failed
    }
}
    
public interface IDriverCommand {}

public sealed class InvokeActionDriverCommand : IDriverCommand
{
    public string ActionName { get; set; } = null!;

    public IWireValue Payload { get; set; } = null!;
        
    public bool ShouldPropagateFailure { get; set; }
}

public sealed class WaitDriverCommand : IDriverCommand
{
    public double? TimeoutInSeconds { get; set; } = null!;
}