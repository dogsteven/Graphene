using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution.Abstractions;

public interface IExecutionEnvironment
{
    Task<IEitherValue<IWireValue, IWireValue>> InvokeAction(string actionName, IWireValue payload);
        
    Task RegisterWaitTimeout(Guid instanceId, int progression, double timeoutInSeconds);
}