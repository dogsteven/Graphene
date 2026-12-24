namespace Graphene.Core.Execution.Abstractions;

/// <summary>
/// An interface for execution environment.
/// </summary>
public interface IExecutionEnvironment
{
    /// <summary>
    /// Invoke a given action. Read the journal to understand the consistency property needed.
    /// </summary>
    /// <param name="actionName">The name of the action.</param>
    /// <param name="payload">The payload of the action.</param>
    /// <param name="shutdownToken">The <c>CancellationToken</c> for shutdown signal.</param>
    /// <remarks>The method must not throw except for the cancellation signal from <c>shutdownToken</c></remarks>
    Task<ActionInvocationResult> InvokeAction(string actionName, byte[] payload, CancellationToken shutdownToken);
    
    /// <summary>
    /// Register wait timeout for a particular wait command. Read the journal to understand the consistency property needed.
    /// </summary>
    /// <param name="instanceId">The identifier of the instance.</param>
    /// <param name="progression">The progression of the wait command.</param>
    /// <param name="timeoutInSeconds">The timeout in seconds.</param>
    /// <param name="shutdownToken">The <c>CancellationToken</c> for shutdown signal.</param>
    /// <remarks>The method must not throw except for the cancellation signal from <c>shutdownToken</c></remarks>
    Task<WaitTimeoutRegistrationResult> RegisterWaitTimeout(Guid instanceId, int progression, double timeoutInSeconds, CancellationToken shutdownToken);
}

public readonly struct ActionInvocationResult
{
    public readonly bool IsSuccessful;
    
    public readonly byte[] Outcome;
    
    public readonly string FailureMessage;
    
    private ActionInvocationResult(bool isSuccessful, byte[] outcome, string failureMessage)
    {
        IsSuccessful = isSuccessful;
        Outcome = outcome;
        FailureMessage = failureMessage;
    }

    public static ActionInvocationResult Success(byte[] outcome)
    {
        return new ActionInvocationResult(true, outcome, null!);
    }

    public static ActionInvocationResult Failure(string failureMessage)
    {
        return new ActionInvocationResult(false, null!, failureMessage);
    }
}

public readonly struct WaitTimeoutRegistrationResult
{
    public readonly bool IsSuccessful;
    
    public readonly string FailureMessage;

    private WaitTimeoutRegistrationResult(bool isSuccessful, string failureMessage)
    {
        IsSuccessful = isSuccessful;
        FailureMessage = failureMessage;
    }
    
    public static WaitTimeoutRegistrationResult Success(byte[] outcome)
    {
        return new WaitTimeoutRegistrationResult(true, null!);
    }

    public static WaitTimeoutRegistrationResult Failure(string failureMessage)
    {
        return new WaitTimeoutRegistrationResult(false, failureMessage);
    }
}