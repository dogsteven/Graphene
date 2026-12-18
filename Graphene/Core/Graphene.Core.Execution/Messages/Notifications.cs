namespace Graphene.Core.Execution.Messages;

public interface INotification { }

public sealed class WaitTimeoutNotification : INotification
{
    public int Progression { get; set; }
}

public sealed class SignalNotification : INotification
{
    public string Channel { get; set; } = null!;

    public byte[] Payload { get; set; } = null!;
}