namespace Graphene.Core.Execution.Abstractions;

/// <summary>
/// Provides external side-effecting operations for a workflow run.
/// </summary>
/// <remarks>
/// <see cref="WorkflowRunExecutor"/> invokes these methods only during live <see cref="WorkflowRunExecutor.Advance"/>, never during replay or notification handling.
/// Environmental transient failures must be reported via <see cref="ActionInvocationResult.Failure(string)"/> or <see cref="WaitTimeoutRegistrationResult.Failure(string)"/>.
/// Implementations must throw <see cref="OperationCanceledException"/> only when canceled by the supplied shutdown token; any other exception, or returning a successful <see cref="ActionInvocationResult"/> with a <see langword="null"/> <see cref="ActionInvocationResult.Outcome"/>, is treated as an internal technical failure and transitions the executor to <see cref="ExecutorPhase.Faulted"/>.
/// </remarks>
public interface IExecutionEnvironment
{
    /// <summary>
    /// Invokes a named action with the given serialized payload.
    /// </summary>
    /// <param name="actionName">The action identifier.</param>
    /// <param name="payload">The serialized action input.</param>
    /// <param name="shutdownToken">Cancellation token signaled when the executor shuts down.</param>
    Task<ActionInvocationResult> InvokeAction(string actionName, byte[] payload, CancellationToken shutdownToken);

    /// <summary>
    /// Registers an asynchronous timeout trigger bound to a specific run and command progression.
    /// </summary>
    /// <param name="runId">The identifier of the workflow run.</param>
    /// <param name="progression">The progression index of the wait command.</param>
    /// <param name="timeoutInSeconds">The timeout duration in seconds.</param>
    /// <param name="shutdownToken">Cancellation token signaled when the executor shuts down.</param>
    Task<WaitTimeoutRegistrationResult> RegisterWaitTimeout(Guid runId, int progression, double timeoutInSeconds, CancellationToken shutdownToken);
}

/// <summary>
/// Represents the outcome of an external action invocation.
/// </summary>
public readonly struct ActionInvocationResult
{
    public readonly bool IsSuccessful;

    public readonly byte[]? Outcome;

    public readonly string? FailureMessage;

    private ActionInvocationResult(bool isSuccessful, byte[]? outcome, string? failureMessage)
    {
        IsSuccessful = isSuccessful;
        Outcome = outcome;
        FailureMessage = failureMessage;
    }

    public static ActionInvocationResult Success(byte[] outcome)
    {
        ArgumentNullException.ThrowIfNull(outcome);
        return new ActionInvocationResult(true, outcome, null);
    }

    public static ActionInvocationResult Failure(string failureMessage)
    {
        ArgumentNullException.ThrowIfNull(failureMessage);
        return new ActionInvocationResult(false, null, failureMessage);
    }
}

/// <summary>
/// Represents the outcome of registering a wait timeout trigger.
/// </summary>
public readonly struct WaitTimeoutRegistrationResult
{
    public readonly bool IsSuccessful;

    public readonly string? FailureMessage;

    private WaitTimeoutRegistrationResult(bool isSuccessful, string? failureMessage)
    {
        IsSuccessful = isSuccessful;
        FailureMessage = failureMessage;
    }

    public static WaitTimeoutRegistrationResult Success()
    {
        return new WaitTimeoutRegistrationResult(true, null);
    }

    public static WaitTimeoutRegistrationResult Failure(string failureMessage)
    {
        ArgumentNullException.ThrowIfNull(failureMessage);
        return new WaitTimeoutRegistrationResult(false, failureMessage);
    }
}
