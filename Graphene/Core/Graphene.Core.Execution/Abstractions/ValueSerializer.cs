namespace Graphene.Core.Execution.Abstractions;

/// <summary>
/// Deterministically serializes engine-produced values (such as a <see cref="bool"/> wait outcome) into non-null wire bytes understood by <see cref="IWorkflowDriver"/>.
/// </summary>
/// <remarks>
/// Returning <see langword="null"/> or throwing any exception is treated by <see cref="WorkflowRunExecutor"/> as an internal technical failure and transitions the executor to <see cref="ExecutorPhase.Faulted"/>.
/// </remarks>
public interface IValueSerializer
{
    byte[] Serialize<TValue>(TValue value);
}
