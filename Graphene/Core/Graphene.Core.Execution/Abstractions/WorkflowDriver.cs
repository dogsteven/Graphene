namespace Graphene.Core.Execution.Abstractions;

/// <summary>
/// Drives a single workflow coroutine from an external execution coordinator.
/// </summary>
/// <remarks>
/// Callers serialize all invocations on an instance except <see cref="Shutdown"/>,
/// which is safe to invoke concurrently with shutdown signaling.
/// </remarks>
public interface IWorkflowDriver
{
    /// <summary>
    /// Resumes the main orchestration by supplying the previous command outcome
    /// and advancing to the next command boundary or terminal state.
    /// </summary>
    /// <param name="outcome">
    /// The serialized outcome of the preceding command, or <see langword="null"/> on initial activation.
    /// </param>
    /// <remarks>
    /// Implementations report workflow exceptions through
    /// <see cref="WorkflowDriverAdvancement.Failed(Exception)"/> instead of throwing.
    /// </remarks>
    Task<WorkflowDriverAdvancement> Advance(byte[]? outcome);

    /// <summary>
    /// Invokes the registered handler for an external signal channel when present.
    /// </summary>
    /// <param name="channel">The target signal channel name.</param>
    /// <param name="payload">The serialized signal payload.</param>
    Task InvokeSignalHandler(string channel, byte[] payload);

    /// <summary>
    /// Evaluates the active wait condition and returns <see langword="false"/> when not waiting.
    /// </summary>
    Task<bool> EvaluateWaitCondition();

    /// <summary>
    /// Retrieves the serialized result produced by a completed workflow.
    /// </summary>
    Task<byte[]> RetrieveResult();

    /// <summary>
    /// Stops the workflow driver and releases associated resources idempotently.
    /// </summary>
    Task Shutdown();
}

/// <summary>
/// Represents the result of one <see cref="IWorkflowDriver.Advance"/> call.
/// </summary>
public readonly struct WorkflowDriverAdvancement
{
    public readonly AdvancementStatus Status;

    public readonly IDriverCommand? Command;

    public readonly Exception? Failure;

    private WorkflowDriverAdvancement(AdvancementStatus status, IDriverCommand? command, Exception? failure)
    {
        Status = status;
        Command = command;
        Failure = failure;
    }

    public static WorkflowDriverAdvancement Progressed(IDriverCommand command)
    {
        ArgumentNullException.ThrowIfNull(command);
        return new WorkflowDriverAdvancement(AdvancementStatus.Progressed, command, null);
    }

    public static WorkflowDriverAdvancement Completed()
    {
        return new WorkflowDriverAdvancement(AdvancementStatus.Completed, null, null);
    }

    public static WorkflowDriverAdvancement Failed(Exception failure)
    {
        ArgumentNullException.ThrowIfNull(failure);
        return new WorkflowDriverAdvancement(AdvancementStatus.Failed, null, failure);
    }

    public enum AdvancementStatus
    {
        Progressed,
        Completed,
        Failed
    }
}

/// <summary>
/// Marker interface for commands emitted by an <see cref="IWorkflowDriver"/>.
/// </summary>
public interface IDriverCommand;

/// <summary>
/// Requests invocation of an external action through <see cref="IExecutionEnvironment"/>.
/// </summary>
public sealed class InvokeActionDriverCommand : IDriverCommand
{
    public required string ActionName { get; set; }

    public required byte[] Payload { get; set; }
}

/// <summary>
/// Requests pausing execution until a wait condition is satisfied or an optional duration elapses.
/// </summary>
public sealed class WaitDriverCommand : IDriverCommand
{
    public double? TimeoutInSeconds { get; set; }
}
