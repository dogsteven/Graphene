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
                var taskSlot = taskSlotInfo.TaskSlot;
                ValidateTaskSlot(runId, version, taskSlot);

                var runState = await PrepareRunState(runId, version, taskSlotInfo).ConfigureAwait(false);

                if (runState != null)
                {
                    var shouldEvict = true;
                    var shutdownRegistration = _shutdownToken.Register(static state => _ = SafeShutdown((WorkflowRunExecutor)state!), runState.Executor);

                    try
                    {
                        var shouldHandleNotifications = true;
                        var shouldCommitNormal = true;

                        if (taskSlot.Stage == WorkflowRunTaskSlotStage.Advancement)
                        {
                            var maxAdvancements = taskSlot.MaxAdvancements!.Value;
                            var previousAdvancedCount = taskSlot.AdvancedCount!.Value;
                            var advancementResult = await runState.Executor.Advance(maxAdvancements - previousAdvancedCount).ConfigureAwait(false);

                            switch (advancementResult.Status)
                            {
                                case RunAdvancementStatus.TransientlyFailed:
                                {
                                    // Skip notifications until the interrupted turn boundary finishes.
                                    var pendingExecutionEvents = runState.Executor.PendingExecutionEvents;
                                    var nextExecutionHistoryLength = runState.ExecutionHistoryLength + pendingExecutionEvents.Count;

                                    var snapshot = CreateSnapshot(
                                        version + 1,
                                        runState.Executor.ParentRunId,
                                        runState.BlueprintId,
                                        runState.Input,
                                        nextExecutionHistoryLength,
                                        CreateExecutionProgress(runState.Executor, null),
                                        new WorkflowRunTaskSlot
                                        {
                                            Stage = WorkflowRunTaskSlotStage.Advancement,
                                            MaxAdvancements = maxAdvancements,
                                            AdvancedCount = previousAdvancedCount + advancementResult.AdvancedCount
                                        },
                                        CreateTransientFailureSuspensionInfo(advancementResult.TransientFailure ?? "Environment invocation failed transiently."),
                                        null);

                                    if (await _runStore.Commit(runId, version, taskSlotInfo.ConcurrencyToken, snapshot, pendingExecutionEvents, _shutdownToken).ConfigureAwait(false))
                                    {
                                        isCommitted = true;

                                        if (!_shutdownToken.IsCancellationRequested)
                                        {
                                            runState.Executor.ClearPendingExecutionEvents();
                                            ++runState.Version;
                                            runState.ExecutionHistoryLength = nextExecutionHistoryLength;
                                            shouldEvict = false;
                                        }
                                    }

                                    shouldHandleNotifications = false;
                                    shouldCommitNormal = false;
                                    break;
                                }

                                case RunAdvancementStatus.Faulted:
                                {
                                    var pendingExecutionEvents = runState.Executor.PendingExecutionEvents;
                                    var nextExecutionHistoryLength = runState.ExecutionHistoryLength + pendingExecutionEvents.Count;

                                    var snapshot = CreateSnapshot(
                                        version + 1,
                                        runState.Executor.ParentRunId,
                                        runState.BlueprintId,
                                        runState.Input,
                                        nextExecutionHistoryLength,
                                        CreateExecutionProgress(runState.Executor, null),
                                        new WorkflowRunTaskSlot
                                        {
                                            Stage = WorkflowRunTaskSlotStage.Advancement,
                                            MaxAdvancements = maxAdvancements,
                                            AdvancedCount = previousAdvancedCount + advancementResult.AdvancedCount
                                        },
                                        CreateFaultSuspensionInfo(WorkflowRunFaultStage.Advancement, runState.Executor, advancementResult.Fault!),
                                        null);

                                    if (await _runStore.Commit(runId, version, taskSlotInfo.ConcurrencyToken, snapshot, pendingExecutionEvents, _shutdownToken).ConfigureAwait(false))
                                    {
                                        isCommitted = true;
                                    }

                                    shouldHandleNotifications = false;
                                    shouldCommitNormal = false;
                                    break;
                                }

                                case RunAdvancementStatus.Completed:
                                    shouldHandleNotifications = false;
                                    break;

                                case RunAdvancementStatus.Progressible:
                                case RunAdvancementStatus.Waiting:
                                    break;

                                default:
                                    throw new InvalidOperationException($"Run {runId} (version {version}) returned unsupported advancement status: {advancementResult.Status}.");
                            }
                        }

                        if (shouldHandleNotifications && runState.Executor.Status == RunExecutionStatus.Running)
                        {
                            var notifications = await _inboxStore.RetrieveNotifications(runId, runState.Executor.InboxCursor, NotificationBatchSize, _shutdownToken).ConfigureAwait(false);
                            var notificationHandlingResult = await runState.Executor.HandleNotifications(notifications).ConfigureAwait(false);

                            switch (notificationHandlingResult.Status)
                            {
                                case RunNotificationHandlingStatus.Succeeded:
                                    break;

                                case RunNotificationHandlingStatus.Faulted:
                                {
                                    var pendingExecutionEvents = runState.Executor.PendingExecutionEvents;
                                    var nextExecutionHistoryLength = runState.ExecutionHistoryLength + pendingExecutionEvents.Count;

                                    var snapshot = CreateSnapshot(
                                        version + 1,
                                        runState.Executor.ParentRunId,
                                        runState.BlueprintId,
                                        runState.Input,
                                        nextExecutionHistoryLength,
                                        CreateExecutionProgress(runState.Executor, null),
                                        new WorkflowRunTaskSlot
                                        {
                                            Stage = WorkflowRunTaskSlotStage.NotificationHandling,
                                            MaxAdvancements = null,
                                            AdvancedCount = null
                                        },
                                        CreateFaultSuspensionInfo(WorkflowRunFaultStage.NotificationHandling, runState.Executor, notificationHandlingResult.Fault!),
                                        null);

                                    if (await _runStore.Commit(runId, version, taskSlotInfo.ConcurrencyToken, snapshot, pendingExecutionEvents, _shutdownToken).ConfigureAwait(false))
                                    {
                                        isCommitted = true;
                                    }

                                    shouldCommitNormal = false;
                                    break;
                                }

                                default:
                                    throw new InvalidOperationException($"Run {runId} (version {version}) returned unsupported notification handling status: {notificationHandlingResult.Status}.");
                            }
                        }

                        if (shouldCommitNormal)
                        {
                            byte[]? runResult = null;

                            if (runState.Executor.Status == RunExecutionStatus.Completed)
                            {
                                runResult = runState.Executor.Result ?? throw new InvalidOperationException($"Run {runId} (version {version}) completed without a result.");
                            }

                            var pendingExecutionEvents = runState.Executor.PendingExecutionEvents;
                            var nextExecutionHistoryLength = runState.ExecutionHistoryLength + pendingExecutionEvents.Count;

                            var snapshot = CreateSnapshot(
                                version + 1,
                                runState.Executor.ParentRunId,
                                runState.BlueprintId,
                                runState.Input,
                                nextExecutionHistoryLength,
                                CreateExecutionProgress(runState.Executor, runResult),
                                null,
                                null,
                                null);

                            if (await _runStore.Commit(runId, version, taskSlotInfo.ConcurrencyToken, snapshot, pendingExecutionEvents, _shutdownToken).ConfigureAwait(false))
                            {
                                isCommitted = true;

                                if (runState.Executor.Status == RunExecutionStatus.Running && !_shutdownToken.IsCancellationRequested)
                                {
                                    runState.Executor.ClearPendingExecutionEvents();
                                    ++runState.Version;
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

    private async Task<WorkflowRunState?> PrepareRunState(Guid runId, int version, WorkflowRunTaskSlotInfo taskSlotInfo)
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

        if (executionInfo.ExecutionProgress is null)
        {
            throw new InvalidOperationException($"Run {runId} (version {version}) reported null execution progress.");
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

                var replayResult = await executor.ReplaySegment(executionEventSegment).ConfigureAwait(false);

                switch (replayResult.Status)
                {
                    case RunReplayStatus.Succeeded:
                        executionHistoryLength += executionEventSegment.Length;
                        break;

                    case RunReplayStatus.Drifted:
                    {
                        var snapshot = CreateSnapshot(
                            version + 1,
                            executionInfo.ParentRunId,
                            executionInfo.BlueprintId,
                            executionInfo.Input,
                            executionInfo.ExecutionHistoryLength,
                            null,
                            null,
                            null,
                            new WorkflowRunDriftInfo
                            {
                                Progression = executor.Progression,
                                Message = replayResult.DriftReason!
                            });

                        await _runStore.Commit(runId, version, executionInfo.ConcurrencyToken, snapshot, [], _shutdownToken).ConfigureAwait(false);
                        return null;
                    }

                    case RunReplayStatus.Faulted:
                    {
                        var snapshot = CreateSnapshot(
                            version + 1,
                            executionInfo.ParentRunId,
                            executionInfo.BlueprintId,
                            executionInfo.Input,
                            executionInfo.ExecutionHistoryLength,
                            executionInfo.ExecutionProgress,
                            taskSlotInfo.TaskSlot,
                            CreateFaultSuspensionInfo(WorkflowRunFaultStage.Replay, executor, replayResult.Fault!),
                            null);

                        await _runStore.Commit(runId, version, executionInfo.ConcurrencyToken, snapshot, [], _shutdownToken).ConfigureAwait(false);
                        return null;
                    }

                    default:
                        throw new InvalidOperationException($"Run {runId} (version {version}) returned unsupported replay status: {replayResult.Status}.");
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

    private static void ValidateTaskSlot(Guid runId, int version, WorkflowRunTaskSlot taskSlot)
    {
        if (taskSlot is null)
        {
            throw new InvalidOperationException($"Run {runId} (version {version}) has a null task slot.");
        }

        switch (taskSlot.Stage)
        {
            case WorkflowRunTaskSlotStage.Advancement:
                if (taskSlot.MaxAdvancements is not > 0 || taskSlot.AdvancedCount is not >= 0 || taskSlot.AdvancedCount.Value >= taskSlot.MaxAdvancements.Value)
                {
                    throw new InvalidOperationException($"Run {runId} (version {version}) has invalid task slot bounds: MaxAdvancements={taskSlot.MaxAdvancements}, AdvancedCount={taskSlot.AdvancedCount}.");
                }

                break;

            case WorkflowRunTaskSlotStage.NotificationHandling:
                break;

            default:
                throw new InvalidOperationException($"Run {runId} (version {version}) has unsupported task slot stage: {taskSlot.Stage}.");
        }
    }

    private static WorkflowRunExecutionProgress CreateExecutionProgress(WorkflowRunExecutor executor, byte[]? runResult)
    {
        return new WorkflowRunExecutionProgress
        {
            IsWaiting = executor.IsWaiting,
            ExecutionStatus = executor.Status,
            InboxCursor = executor.InboxCursor,
            Result = runResult
        };
    }

    private static WorkflowRunSnapshot CreateSnapshot(
        int version,
        Guid? parentRunId,
        Guid blueprintId,
        byte[] input,
        int executionHistoryLength,
        WorkflowRunExecutionProgress? executionProgress,
        WorkflowRunTaskSlot? taskSlot,
        WorkflowRunSuspensionInfo? suspension,
        WorkflowRunDriftInfo? drift)
    {
        return new WorkflowRunSnapshot
        {
            Version = version,
            ParentRunId = parentRunId,
            BlueprintId = blueprintId,
            Input = input,
            ExecutionHistoryLength = executionHistoryLength,
            ExecutionProgress = executionProgress,
            TaskSlot = taskSlot,
            Suspension = suspension,
            Drift = drift
        };
    }

    private static WorkflowRunSuspensionInfo CreateTransientFailureSuspensionInfo(string transientFailure)
    {
        return new WorkflowRunSuspensionInfo
        {
            Reason = WorkflowRunSuspensionReason.TransientFailure,
            TransientFailure = transientFailure,
            Fault = null
        };
    }

    private static WorkflowRunSuspensionInfo CreateFaultSuspensionInfo(WorkflowRunFaultStage stage, WorkflowRunExecutor executor, Exception fault)
    {
        return new WorkflowRunSuspensionInfo
        {
            Reason = WorkflowRunSuspensionReason.Fault,
            TransientFailure = null,
            Fault = new WorkflowRunFaultInfo
            {
                Stage = stage,
                Progression = executor.Progression,
                InboxCursor = executor.InboxCursor,
                Message = fault.Message,
                ExceptionDetails = fault.ToString()
            }
        };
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
