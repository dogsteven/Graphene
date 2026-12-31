namespace Graphene.Core.Execution.Exceptions;

/// <summary>
/// Thrown when an operation is aborted or rejected because the executor has shut down.
/// </summary>
public sealed class ExecutionShutdownException : Exception
{
    public ExecutionShutdownException() : base("The workflow run executor has shut down.")
    {
    }
}