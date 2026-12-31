namespace Graphene.Core.Execution.Exceptions;

/// <summary>
/// Thrown when deterministic history replay diverges from the workflow driver's execution.
/// </summary>
public sealed class ExecutionDriftException : Exception
{
    public Guid RunId { get; }

    public int Progression { get; }

    public ExecutionDriftException(Guid runId, int progression, string message) : base(message)
    {
        RunId = runId;
        Progression = progression;
    }
}