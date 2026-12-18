namespace Graphene.Core.Execution.Abstractions;

/// <summary>
/// An interface for workflow driver with the following capabilities:
/// <list type="bullet">
///   <item>
///     <term><c>Advance</c>: </term>
///     <description>Advance the main orchestration to the next command submission point.</description>
///   </item>
///   <item>
///     <term><c>InvokeSignalHandler</c>: </term>
///     <description>Invoke the signal handler if any.</description>
///   </item>
///   <item>
///     <term><c>EvaluateWaitCondition</c>: </term>
///     <description>Evaluate the current wait condition if any, otherwise return `false`.</description>
///   </item>
///   <item>
///     <term><c>RetrieveResult</c>: </term>
///     <description>Retrieve the result.</description>
///   </item>
/// </list>
///
/// <c>Shutdown</c> clean up and shutdown the driver. After shutting down, the driver can not be used anymore.
/// </summary>
/// <remarks>At any point, there is at most one method being executed. The implementers don't need to serialize concurrent executions.</remarks>
public interface IWorkflowDriver
{
    /// <summary>
    /// Resume the main orchestration, advance the main orchestration to the next command submission point.
    /// </summary>
    /// <param name="outcome">The outcome for the previous command.</param>
    /// <remarks>This method must not throw, any exception is returned with <c>AdvancementStatus</c> set to <c>Failed</c>.</remarks>
    Task<WorkflowDriverAdvancement> Advance(byte[] outcome);
    
    /// <summary>
    /// Invoke the corresponding signal handler of a given channel if any.
    /// </summary>
    /// <param name="channel">The channel corresponding to the signal.</param>
    /// <param name="payload">The payload of the signal.</param>
    /// <remarks>The method must not throw.</remarks>
    Task InvokeSignalHandler(string channel, byte[] payload);
    
    /// <summary>
    /// Evaluate the current wait condition, returns <c>false</c> if it is not waiting.  
    /// </summary>
    /// <remarks>The method must not throw.</remarks>
    Task<bool> EvaluateWaitCondition();
    
    /// <summary>
    /// Retrieve the current result;
    /// </summary>
    /// <remarks>The method must not throw.</remarks>
    Task<byte[]> RetrieveResult();

    /// <summary>
    /// Shutdown the workflow driver.
    /// </summary>
    /// <remarks>The method must not throw and must be idempotent.</remarks>
    Task Shutdown();
}

public readonly struct WorkflowDriverAdvancement
{
    public readonly AdvancementStatus Status;
    
    public readonly IDriverCommand Command;

    public readonly Exception Failure;

    private WorkflowDriverAdvancement(AdvancementStatus status, IDriverCommand command, Exception failure)
    {
        Status = status;
        Command = command;
        Failure = failure;
    }

    public static WorkflowDriverAdvancement Progressed(IDriverCommand command)
    {
        return new WorkflowDriverAdvancement(AdvancementStatus.Progressed, command, null!);
    }

    public static WorkflowDriverAdvancement Completed()
    {
        return new WorkflowDriverAdvancement(AdvancementStatus.Completed, null!, null!);
    }

    public static WorkflowDriverAdvancement Failed(Exception failure)
    {
        return new WorkflowDriverAdvancement(AdvancementStatus.Failed, null!, failure);
    }
    
    public enum AdvancementStatus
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

    public byte[] Payload { get; set; } = null!;
}

public sealed class WaitDriverCommand : IDriverCommand
{
    public double? TimeoutInSeconds { get; set; } = null!;
}