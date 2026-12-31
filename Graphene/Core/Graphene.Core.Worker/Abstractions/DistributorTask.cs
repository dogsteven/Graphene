namespace Graphene.Core.Worker.Abstractions;

public interface IDistributorTask
{
    Guid RunId { get; }
    int Version { get; }
    
    Task Acknowledge();
    Task NegativeAcknowledge();
}