namespace Graphene.Core.Execution.Abstractions;

/// <summary>
/// Stateful, step-driven execution driver for a single workflow run.
/// </summary>
/// <remarks>
/// <see cref="WorkflowRunExecutor"/> serializes all calls to <see cref="Advance"/>, <see cref="InvokeSignalHandler"/>, <see cref="EvaluateWaitCondition"/>, and <see cref="RetrieveResult"/>, and guarantees none of them are invoked concurrently with or after <see cref="Shutdown"/>.
/// Even though access is serialized, implementers must ensure each call completes cleanly on its own without interfering with other calls.
/// Operational methods may throw after <see cref="Shutdown"/>; this is harmless because the executor guarantees it cannot happen.
/// Any exception thrown by <see cref="Advance"/>, <see cref="InvokeSignalHandler"/>, <see cref="EvaluateWaitCondition"/>, or <see cref="RetrieveResult"/>, or returning an invalid command or <see langword="null"/> run output, is treated by the executor as an internal technical failure and transitions the executor to <see cref="ExecutorPhase.Faulted"/>.
/// </remarks>
public interface IWorkflowDriver
{
    /// <summary>
    /// Advances workflow logic by supplying the previous command outcome and returns the next command or completion.
    /// </summary>
    /// <param name="outcome">The serialized outcome of the preceding command, or <see langword="null"/> on the initial step.</param>
    Task<WorkflowDriverAdvancementResult> Advance(byte[]? outcome);

    /// <summary>
    /// Invokes the signal handler for a channel when registered. Must be deterministic and externally side-effect-free; it may update internal run state (which can satisfy an active wait condition).
    /// </summary>
    /// <param name="channel">The target signal channel name.</param>
    /// <param name="payload">The serialized signal payload.</param>
    Task InvokeSignalHandler(string channel, byte[] payload);

    /// <summary>
    /// Deterministically and without external side effects evaluates the active wait condition, returning <see langword="false"/> when not waiting.
    /// </summary>
    Task<bool> EvaluateWaitCondition();

    /// <summary>
    /// Retrieves the non-null serialized final output of a completed workflow run.
    /// </summary>
    Task<byte[]> RetrieveResult();

    /// <summary>
    /// Stops the driver and releases associated resources idempotently (best-effort teardown).
    /// </summary>
    Task Shutdown();
}

/// <summary>
/// Represents the result of one <see cref="IWorkflowDriver.Advance"/> call.
/// </summary>
public readonly struct WorkflowDriverAdvancementResult
{
    public readonly AdvancementStatus Status;

    public readonly IDriverCommand? Command;

    private WorkflowDriverAdvancementResult(AdvancementStatus status, IDriverCommand? command)
    {
        Status = status;
        Command = command;
    }

    public static WorkflowDriverAdvancementResult Progressed(IDriverCommand command)
    {
        ArgumentNullException.ThrowIfNull(command);
        return new WorkflowDriverAdvancementResult(AdvancementStatus.Progressed, command);
    }

    public static WorkflowDriverAdvancementResult Completed()
    {
        return new WorkflowDriverAdvancementResult(AdvancementStatus.Completed, null);
    }

    public enum AdvancementStatus
    {
        Progressed,
        Completed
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
