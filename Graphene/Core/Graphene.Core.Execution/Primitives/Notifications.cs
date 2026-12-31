namespace Graphene.Core.Execution.Primitives;

/// <summary>
/// Marker interface for asynchronous notifications delivered to a workflow run.
/// </summary>
public interface INotification;

public sealed class WaitTimeoutNotification : INotification
{
    public int Progression { get; set; }
}

public sealed class SignalNotification : INotification
{
    public required string Channel { get; set; }

    public required byte[] Payload { get; set; }
}