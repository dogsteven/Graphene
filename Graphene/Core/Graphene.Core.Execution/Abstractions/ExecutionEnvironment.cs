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
    Task<bool> RegisterWaitTimeout(Guid instanceId, int progression, double timeoutInSeconds, CancellationToken shutdownToken);
}

public readonly struct ActionInvocationResult
{
    public readonly bool IsSuccessful;
    
    public readonly byte[] Payload;
    
    private ActionInvocationResult(bool isSuccessful, byte[] payload)
    {
        IsSuccessful = isSuccessful;
        Payload = payload;
    }

    public static ActionInvocationResult Success(byte[] payload)
    {
        return new ActionInvocationResult(true, payload);
    }

    public static ActionInvocationResult Failure(byte[] payload)
    {
        return new ActionInvocationResult(false, payload);
    }
}