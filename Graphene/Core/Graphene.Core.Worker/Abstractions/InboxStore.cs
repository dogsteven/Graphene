using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Worker.Abstractions;

public interface INotificationInboxStore
{
    Task<IReadOnlyList<INotification>> RetrieveNotifications(Guid runId, int offset, int maxCount, CancellationToken cancellationToken);
}
