using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution.Abstractions;

public interface IGrapheneExecutionEnvironment
{
    Task<IEitherValue<IWireValue, IWireValue>> InvokeActionAsync(string actionName, IWireValue payload);
        
    Task RegisterWaitTimeoutAsync(Guid instanceId, int progression, double timeoutInSeconds);
}