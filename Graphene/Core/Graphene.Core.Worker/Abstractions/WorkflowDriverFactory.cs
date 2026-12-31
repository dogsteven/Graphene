using Graphene.Core.Execution.Abstractions;

namespace Graphene.Core.Worker.Abstractions;

public interface IWorkflowDriverFactory
{
    Task<IWorkflowDriver> Create(Guid blueprintId, byte[] input, CancellationToken cancellationToken);
}