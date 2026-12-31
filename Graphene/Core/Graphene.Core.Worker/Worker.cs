using Graphene.Core.Execution;
using Graphene.Core.Execution.Abstractions;
using Graphene.Core.Execution.Exceptions;
using Graphene.Core.Worker.Abstractions;

namespace Graphene.Core.Worker;

/// <summary>
/// Handles version-pinned distributor tasks using cached or replayed workflow executors.
/// </summary>
public sealed class WorkflowWorker
{
    private const int ReplaySegmentSize = 100;
    private const int NotificationBatchSize = 20;

    private readonly IWorkflowRunStore _runStore;
    private readonly INotificationInboxStore _inboxStore;
    private readonly IWorkflowDriverFactory _driverFactory;
    private readonly IValueSerializer _valueSerializer;
    private readonly IExecutionEnvironment _environment;

    private readonly IConcurrentCache<Guid, WorkflowRunState> _runStateCache;

    private readonly Lock _lifecycleLock = new();
    private readonly CancellationTokenSource _shutdownTokenSource = new();
    private readonly CancellationToken _shutdownToken;
    private readonly TaskCompletionSource _drainedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private int _activeHandles;
    private bool _isShutDown;
    private Task? _shutdownTask;

    public WorkflowWorker(
        IWorkflowRunStore runStore,
        INotificationInboxStore inboxStore,
        IWorkflowDriverFactory driverFactory,
        IValueSerializer valueSerializer,
        IExecutionEnvironment environment,
        IConcurrentCacheFactory<Guid, WorkflowRunState> cacheFactory)
    {
        ArgumentNullException.ThrowIfNull(runStore);
        ArgumentNullException.ThrowIfNull(inboxStore);
        ArgumentNullException.ThrowIfNull(driverFactory);
        ArgumentNullException.ThrowIfNull(valueSerializer);
        ArgumentNullException.ThrowIfNull(environment);
        ArgumentNullException.ThrowIfNull(cacheFactory);

        _runStore = runStore;
        _inboxStore = inboxStore;
        _driverFactory = driverFactory;
        _valueSerializer = valueSerializer;
        _environment = environment;

        _runStateCache = cacheFactory.Create();
        _shutdownToken = _shutdownTokenSource.Token;
    }

    /// <summary>
    /// Executes a distributor task and acknowledges or negative-acknowledges it based on outcome.
    /// </summary>
    public async Task Handle(IDistributorTask distributorTask)
    {
        ArgumentNullException.ThrowIfNull(distributorTask);

        if (!TryEnterHandle())
        {
            await distributorTask.NegativeAcknowledge().ConfigureAwait(false);
            return;
        }

        try
        {
            await HandleCore(distributorTask).ConfigureAwait(false);
        }
        finally
        {
            ExitHandle();
        }
    }

    /// <summary>
    /// Stops accepting new tasks, cancels in-flight work, waits for active calls to finish,
    /// and shuts down all remaining cached workflow executors.
    /// </summary>
    public Task Shutdown()
    {
        TaskCompletionSource shutdownTcs;

        lock (_lifecycleLock)
        {
            if (_shutdownTask != null)
            {
                return _shutdownTask;
            }

            _isShutDown = true;

            if (_activeHandles == 0)
            {
                _drainedTcs.TrySetResult();
            }

            shutdownTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _shutdownTask = shutdownTcs.Task;
        }

        _ = ShutdownCore(shutdownTcs);
        return shutdownTcs.Task;
    }

    private async Task HandleCore(IDistributorTask distributorTask)
    {
        var runId = distributorTask.RunId;
        var version = distributorTask.Version;
        var isCommitted = false;

        try
        {
            // Drop stale deliveries before touching the cache or replaying.
            var taskSlotInfo = await _runStore.RetrieveTaskSlotInfo(runId, _shutdownToken).ConfigureAwait(false);

            if (taskSlotInfo != null && taskSlotInfo.Version == version)
            {
                if (taskSlotInfo.MaxAdvancements <= 0 || taskSlotInfo.DoneAdvancements < 0 || taskSlotInfo.DoneAdvancements >= taskSlotInfo.MaxAdvancements)
                {
                    throw new InvalidOperationException($"Run {runId} (version {version}) has invalid task slot bounds: MaxAdvancements={taskSlotInfo.MaxAdvancements}, DoneAdvancements={taskSlotInfo.DoneAdvancements}.");
                }

                var remainingAdvancements = taskSlotInfo.MaxAdvancements - taskSlotInfo.DoneAdvancements;
                var runState = await PrepareRunState(runId, version).ConfigureAwait(false);

                if (runState != null)
                {
                    var shouldEvict = true;
                    var shutdownRegistration = _shutdownToken.Register(static state => _ = SafeShutdown((WorkflowRunExecutor)state!), runState.Executor);

                    try
                    {
                        var advancement = await runState.Executor.Advance(remainingAdvancements).ConfigureAwait(false);

                        if (advancement.Status == RunAdvancementStatus.TransientlyFailed)
                        {
                            // Skip notifications until the interrupted turn boundary finishes.
                            var pendingExecutionEvents = runState.Executor.PendingExecutionEvents;
                            var nextExecutionHistoryLength = runState.ExecutionHistoryLength + pendingExecutionEvents.Count;

                            var snapshot = new WorkflowRunSnapshot
                            {
                                Version = version + 1,
                                ParentRunId = runState.Executor.ParentRunId,
                                BlueprintId = runState.BlueprintId,
                                Input = runState.Input,
                                ExecutionHistoryLength = nextExecutionHistoryLength,
                                ExecutionProgress = new WorkflowRunExecutionProgress
                                {
                                    IsWaiting = runState.Executor.IsWaiting,
                                    ExecutionStatus = runState.Executor.Status,
                                    InboxCursor = runState.Executor.InboxCursor,
                                    Result = null,
                                    FailureMessage = null
                                },
                                TaskSlot = new WorkflowRunTaskSlot
                                {
                                    MaxAdvancements = taskSlotInfo.MaxAdvancements,
                                    // Snapshot carries the absolute DoneAdvancements for the task slot.
                                    DoneAdvancements = taskSlotInfo.DoneAdvancements + advancement.DoneAdvancements
                                },
                                Suspension = new WorkflowRunSuspensionInfo
                                {
                                    TransientFailure = advancement.TransientFailure ?? "Environment invocation failed transiently."
                                },
                                Drift = null
                            };

                            if (await _runStore.Commit(runId, version, taskSlotInfo.ConcurrencyToken, snapshot, pendingExecutionEvents, _shutdownToken).ConfigureAwait(false))
                            {
                                isCommitted = true;

                                if (!_shutdownToken.IsCancellationRequested)
                                {
                                    runState.Executor.ClearPendingExecutionEvents();
                                    runState.Version++;
                                    runState.ExecutionHistoryLength = nextExecutionHistoryLength;
                                    shouldEvict = false;
                                }
                            }
                        }
                        else
                        {
                            if (advancement.Status != RunAdvancementStatus.Completed && advancement.Status != RunAdvancementStatus.Failed)
                            {
                                var notifications = await _inboxStore.RetrieveNotifications(runId, runState.Executor.InboxCursor, NotificationBatchSize, _shutdownToken).ConfigureAwait(false);
                                await runState.Executor.HandleNotifications(notifications).ConfigureAwait(false);
                            }

                            byte[]? result = null;
                            string? failureMessage = null;

                            if (runState.Executor.Status == RunExecutionStatus.Completed)
                            {
                                result = runState.Executor.Result ?? throw new InvalidOperationException($"Run {runId} (version {version}) completed without a result.");
                            }
                            else if (runState.Executor.Status == RunExecutionStatus.Failed)
                            {
                                failureMessage = runState.Executor.FailureMessage ?? throw new InvalidOperationException($"Run {runId} (version {version}) failed without a failure message.");
                            }

                            var pendingExecutionEvents = runState.Executor.PendingExecutionEvents;
                            var nextExecutionHistoryLength = runState.ExecutionHistoryLength + pendingExecutionEvents.Count;

                            var snapshot = new WorkflowRunSnapshot
                            {
                                Version = version + 1,
                                ParentRunId = runState.Executor.ParentRunId,
                                BlueprintId = runState.BlueprintId,
                                Input = runState.Input,
                                ExecutionHistoryLength = nextExecutionHistoryLength,
                                ExecutionProgress = new WorkflowRunExecutionProgress
                                {
                                    IsWaiting = runState.Executor.IsWaiting,
                                    ExecutionStatus = runState.Executor.Status,
                                    InboxCursor = runState.Executor.InboxCursor,
                                    Result = result,
                                    FailureMessage = failureMessage
                                },
                                TaskSlot = null,
                                Suspension = null,
                                Drift = null
                            };

                            if (await _runStore.Commit(runId, version, taskSlotInfo.ConcurrencyToken, snapshot, pendingExecutionEvents, _shutdownToken).ConfigureAwait(false))
                            {
                                isCommitted = true;

                                if (runState.Executor.Status == RunExecutionStatus.Running && !_shutdownToken.IsCancellationRequested)
                                {
                                    runState.Executor.ClearPendingExecutionEvents();
                                    runState.Version++;
                                    runState.ExecutionHistoryLength = nextExecutionHistoryLength;
                                    shouldEvict = false;
                                }
                            }
                        }
                    }
                    finally
                    {
                        await shutdownRegistration.DisposeAsync().ConfigureAwait(false);

                        if (_shutdownToken.IsCancellationRequested)
                        {
                            shouldEvict = true;
                        }

                        if (shouldEvict)
                        {
                            _runStateCache.Remove(runId);
                            await SafeShutdown(runState.Executor).ConfigureAwait(false);
                        }
                    }
                }
            }
        }
        catch (ExecutionShutdownException)
        {
            if (isCommitted)
            {
                await distributorTask.Acknowledge().ConfigureAwait(false);
                return;
            }

            await distributorTask.NegativeAcknowledge().ConfigureAwait(false);
            return;
        }
        catch (OperationCanceledException) when (_shutdownToken.IsCancellationRequested)
        {
            if (isCommitted)
            {
                await distributorTask.Acknowledge().ConfigureAwait(false);
                return;
            }

            await distributorTask.NegativeAcknowledge().ConfigureAwait(false);
            return;
        }
        catch
        {
            if (!isCommitted)
            {
                await TryNegativeAcknowledge(distributorTask).ConfigureAwait(false);
            }

            throw;
        }

        // Outside try/catch so ack failures don't nack or evict.
        await distributorTask.Acknowledge().ConfigureAwait(false);
    }

    private async Task<WorkflowRunState?> PrepareRunState(Guid runId, int version)
    {
        var runState = _runStateCache.Read(runId);

        if (runState != null && runState.Version == version)
        {
            return runState;
        }

        if (runState != null)
        {
            _runStateCache.Remove(runId);
            await SafeShutdown(runState.Executor).ConfigureAwait(false);
        }

        var executionInfo = await _runStore.RetrieveExecutionInfo(runId, _shutdownToken).ConfigureAwait(false);

        if (executionInfo == null || executionInfo.Version != version)
        {
            return null;
        }

        if (executionInfo.ExecutionHistoryLength < 0)
        {
            throw new InvalidOperationException($"Run {runId} (version {version}) reported negative execution history length: {executionInfo.ExecutionHistoryLength}.");
        }

        var driver = await _driverFactory.Create(executionInfo.BlueprintId, executionInfo.Input, _shutdownToken).ConfigureAwait(false);
        WorkflowRunExecutor executor;

        try
        {
            executor = new WorkflowRunExecutor(runId, executionInfo.ParentRunId, _valueSerializer, driver, _environment);
        }
        catch
        {
            await SafeShutdown(driver).ConfigureAwait(false);
            throw;
        }

        var keepExecutor = false;
        var shutdownRegistration = _shutdownToken.Register(static state => _ = SafeShutdown((WorkflowRunExecutor)state!), executor);

        try
        {
            _shutdownToken.ThrowIfCancellationRequested();

            var executionHistory = _runStore.RetrieveExecutionHistory(runId, _shutdownToken);
            var executionHistoryLength = 0;

            await foreach (var executionEventSegment in executionHistory.Chunk(ReplaySegmentSize).WithCancellation(_shutdownToken).ConfigureAwait(false))
            {
                // Concurrent commit appended past the expected version boundary.
                if (executionEventSegment.Length > executionInfo.ExecutionHistoryLength - executionHistoryLength)
                {
                    return null;
                }

                try
                {
                    await executor.ReplaySegment(executionEventSegment).ConfigureAwait(false);
                    executionHistoryLength += executionEventSegment.Length;
                }
                catch (ExecutionDriftException drifted)
                {
                    var snapshot = new WorkflowRunSnapshot
                    {
                        Version = version + 1,
                        ParentRunId = executionInfo.ParentRunId,
                        BlueprintId = executionInfo.BlueprintId,
                        Input = executionInfo.Input,
                        ExecutionHistoryLength = executionInfo.ExecutionHistoryLength,
                        ExecutionProgress = null,
                        TaskSlot = null,
                        Suspension = null,
                        Drift = new WorkflowRunDriftInfo
                        {
                            Progression = drifted.Progression,
                            Message = drifted.Message
                        }
                    };

                    await _runStore.Commit(runId, version, executionInfo.ConcurrencyToken, snapshot, [], _shutdownToken).ConfigureAwait(false);
                    return null;
                }
            }

            if (executionHistoryLength < executionInfo.ExecutionHistoryLength)
            {
                throw new InvalidOperationException($"Run {runId} (version {version}) history length mismatch: expected {executionInfo.ExecutionHistoryLength}, got {executionHistoryLength}.");
            }

            executor.CompleteReplay();
            _shutdownToken.ThrowIfCancellationRequested();

            runState = new WorkflowRunState
            {
                Executor = executor,
                Version = version,
                BlueprintId = executionInfo.BlueprintId,
                Input = executionInfo.Input,
                ExecutionHistoryLength = executionInfo.ExecutionHistoryLength
            };

            _runStateCache.Insert(runId, runState);
            keepExecutor = true;
            return runState;
        }
        finally
        {
            await shutdownRegistration.DisposeAsync().ConfigureAwait(false);

            if (!keepExecutor)
            {
                await SafeShutdown(executor).ConfigureAwait(false);
            }
        }
    }

    private bool TryEnterHandle()
    {
        lock (_lifecycleLock)
        {
            if (_isShutDown)
            {
                return false;
            }

            _activeHandles++;
            return true;
        }
    }

    private void ExitHandle()
    {
        lock (_lifecycleLock)
        {
            _activeHandles--;

            if (_isShutDown && _activeHandles == 0)
            {
                _drainedTcs.TrySetResult();
            }
        }
    }

    private async Task ShutdownCore(TaskCompletionSource shutdownTcs)
    {
        try
        {
            await _shutdownTokenSource.CancelAsync().ConfigureAwait(false);
            await _drainedTcs.Task.ConfigureAwait(false);
            await ShutdownCachedExecutors().ConfigureAwait(false);
            shutdownTcs.TrySetResult();
        }
        catch (Exception exception)
        {
            shutdownTcs.TrySetException(exception);
        }
    }

    private async Task ShutdownCachedExecutors()
    {
        var cachedStates = _runStateCache.Drain();

        if (cachedStates.Count == 0)
        {
            return;
        }

        var shutdownTasks = new List<Task>(cachedStates.Count);

        foreach (var runState in cachedStates)
        {
            shutdownTasks.Add(SafeShutdown(runState.Executor));
        }

        await Task.WhenAll(shutdownTasks).ConfigureAwait(false);
    }

    private static async Task SafeShutdown(WorkflowRunExecutor executor)
    {
        try
        {
            await executor.Shutdown().ConfigureAwait(false);
        }
        catch
        {
        }
    }

    private static async Task SafeShutdown(IWorkflowDriver driver)
    {
        try
        {
            await driver.Shutdown().ConfigureAwait(false);
        }
        catch
        {
        }
    }

    private static async Task TryNegativeAcknowledge(IDistributorTask distributorTask)
    {
        try
        {
            await distributorTask.NegativeAcknowledge().ConfigureAwait(false);
        }
        catch
        {
        }
    }
}

/// <summary>
/// Cached <see cref="WorkflowRunExecutor"/> and its committed run version.
/// </summary>
public sealed class WorkflowRunState
{
    public required WorkflowRunExecutor Executor { get; set; }

    public required int Version { get; set; }

    public required Guid BlueprintId { get; set; }

    public required byte[] Input { get; set; }

    public required int ExecutionHistoryLength { get; set; }
}