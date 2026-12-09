using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution.Messages;

public interface IGrapheneNotification { }

public sealed class GrapheneWaitTimeoutNotification : IGrapheneNotification
{
    public int Progression { get; set; }
}

public sealed class GrapheneSignalNotification : IGrapheneNotification
{
    public string Channel { get; set; } = null!;

    public IWireValue Payload { get; set; } = null!;
}