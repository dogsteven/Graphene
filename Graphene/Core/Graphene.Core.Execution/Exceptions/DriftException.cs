namespace Graphene.Core.Execution.Exceptions;

public class ExecutionDriftException : Exception
{
    public readonly Guid InstanceId;
        
    public readonly int Progression;

    public ExecutionDriftException(Guid instanceId, int progression, string message) : base(message)
    {
        InstanceId = instanceId;
        Progression = progression;
    }
}