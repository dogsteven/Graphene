using System.IO.Hashing;
using Graphene.Core.Execution.Abstractions;
using Graphene.Core.Execution.Exceptions;
using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution;

/// <summary>
/// Executes a single workflow run in memory by replaying execution history,
/// driving forward orchestration steps, and applying asynchronous notifications.
/// </summary>
/// <remarks>
/// Replay, execution, and event-clearing calls must be serialized by the caller.
/// <see cref="Shutdown"/> is safe to invoke concurrently from any thread to abort in-flight work.
/// </remarks>
public sealed class WorkflowRunExecutor
{
    private const double TimeoutComparisonTolerance = 1e-6;

    private readonly IValueSerializer _valueSerializer;
    private readonly IWorkflowDriver _driver;
    private readonly IExecutionEnvironment _environment;

    private readonly SemaphoreSlim _driverGate = new(1, 1);
    private readonly CancellationTokenSource _shutdownTokenSource = new();
    private readonly CancellationToken _shutdownToken;
    private readonly List<IExecutionEvent> _pendingExecutionEvents = [];

    private Task? _shutdownTask;

    private byte[]? _previousOutcome;
    private IDriverCommand? _currentCommand;

    public Guid RunId { get; }

    public Guid? ParentRunId { get; }

    public ExecutorPhase Phase { get; private set; }

    public RunExecutionStatus Status { get; private set; }

    public bool IsWaiting { get; private set; }

    public byte[]? Result { get; private set; }

    public string? FailureMessage { get; private set; }

    public int InboxCursor { get; private set; }

    public int Progression { get; private set; }

    public IReadOnlyList<IExecutionEvent> PendingExecutionEvents => _pendingExecutionEvents;

    public WorkflowRunExecutor(
        Guid runId,
        Guid? parentRunId,
        IValueSerializer valueSerializer,
        IWorkflowDriver driver,
        IExecutionEnvironment environment)
    {
        ArgumentNullException.ThrowIfNull(valueSerializer);
        ArgumentNullException.ThrowIfNull(driver);
        ArgumentNullException.ThrowIfNull(environment);

        RunId = runId;
        ParentRunId = parentRunId;
        _valueSerializer = valueSerializer;
        _driver = driver;
        _environment = environment;

        _shutdownToken = _shutdownTokenSource.Token;
        Phase = ExecutorPhase.Replaying;
        Status = RunExecutionStatus.Running;
    }

    #region Replay

    /// <summary>
    /// Replays a contiguous segment of historical execution events prior to completing replay.
    /// </summary>
    public async Task ReplaySegment(IEnumerable<IExecutionEvent> executionEvents)
    {
        ArgumentNullException.ThrowIfNull(executionEvents);

        EnsurePhase(ExecutorPhase.Replaying);
        await ReplaySegmentCore(executionEvents).ConfigureAwait(false);
    }

    /// <summary>
    /// Marks historical replay complete and transitions the executor to <see cref="ExecutorPhase.Ready"/>.
    /// </summary>
    public void CompleteReplay()
    {
        // ReSharper disable once MethodSupportsCancellation
        _driverGate.Wait();

        try
        {
            EnsurePhase(ExecutorPhase.Replaying);
            Phase = ExecutorPhase.Ready;
        }
        finally
        {
            _driverGate.Release();
        }
    }

    /// <summary>
    /// Replays all historical execution events and transitions to <see cref="ExecutorPhase.Ready"/>.
    /// </summary>
    public async Task Replay(IEnumerable<IExecutionEvent> executionEvents)
    {
        ArgumentNullException.ThrowIfNull(executionEvents);

        EnsurePhase(ExecutorPhase.Replaying);
        await ReplaySegmentCore(executionEvents).ConfigureAwait(false);

        // ReSharper disable once MethodSupportsCancellation
        await _driverGate.WaitAsync().ConfigureAwait(false);

        try
        {
            EnsurePhase(ExecutorPhase.Replaying);
            Phase = ExecutorPhase.Ready;
        }
        finally
        {
            _driverGate.Release();
        }
    }

    private async Task ReplaySegmentCore(IEnumerable<IExecutionEvent> executionEvents)
    {
        foreach (var executionEvent in executionEvents)
        {
            ArgumentNullException.ThrowIfNull(executionEvent);

            await SerializeDriverAccess(ExecutorPhase.Replaying, async () =>
            {
                if (Status != RunExecutionStatus.Running)
                {
                    throw new ExecutionDriftException(RunId, Progression, "Execution events exist after termination.");
                }

                switch (executionEvent)
                {
                    case ActionInvokedExecutionEvent actionInvoked:
                        await ReplayActionInvoked(actionInvoked).ConfigureAwait(false);
                        break;

                    case WaitExecutedExecutionEvent waitExecuted:
                        await ReplayWaitExecuted(waitExecuted).ConfigureAwait(false);
                        break;

                    case SignalHandledExecutionEvent signalHandled:
                        await ReplaySignalHandled(signalHandled).ConfigureAwait(false);
                        break;

                    case WaitTimeoutHandledExecutionEvent waitTimeoutHandled:
                        ReplayWaitTimeoutHandled(waitTimeoutHandled);
                        break;

                    case ExecutionCompletedExecutionEvent:
                        await ReplayExecutionCompleted().ConfigureAwait(false);
                        break;

                    case ExecutionFailedExecutionEvent executionFailed:
                        await ReplayExecutionFailed(executionFailed).ConfigureAwait(false);
                        break;

                    default:
                        throw new InvalidOperationException($"Unsupported execution event type: {executionEvent.GetType().Name}.");
                }
            }).ConfigureAwait(false);
        }
    }

    private async Task ReplayActionInvoked(ActionInvokedExecutionEvent actionInvoked)
    {
        if (IsWaiting)
        {
            throw new ExecutionDriftException(RunId, Progression, "Encountered ActionInvoked while waiting.");
        }

        var advancement = await _driver.Advance(_previousOutcome).ConfigureAwait(false);

        if (advancement.Status != WorkflowDriverAdvancement.AdvancementStatus.Progressed)
        {
            throw new ExecutionDriftException(RunId, Progression, "Driver terminated before matching ActionInvoked.");
        }

        if (advancement.Command is not InvokeActionDriverCommand invokeAction)
        {
            throw new ExecutionDriftException(RunId, Progression, "Driver command does not match ActionInvoked.");
        }

        if (invokeAction.ActionName != actionInvoked.ActionName)
        {
            throw new ExecutionDriftException(RunId, Progression, "Action name mismatch during replay.");
        }

        if (Crc32.HashToUInt32(invokeAction.Payload) != actionInvoked.Checksum)
        {
            throw new ExecutionDriftException(RunId, Progression, "Action payload checksum mismatch during replay.");
        }

        CompleteCurrentCommand(actionInvoked.Outcome);
    }

    private async Task ReplayWaitExecuted(WaitExecutedExecutionEvent waitExecuted)
    {
        if (IsWaiting)
        {
            throw new ExecutionDriftException(RunId, Progression, "Encountered WaitExecuted while waiting.");
        }

        var advancement = await _driver.Advance(_previousOutcome).ConfigureAwait(false);

        if (advancement.Status != WorkflowDriverAdvancement.AdvancementStatus.Progressed)
        {
            throw new ExecutionDriftException(RunId, Progression, "Driver terminated before matching WaitExecuted.");
        }

        if (advancement.Command is not WaitDriverCommand wait)
        {
            throw new ExecutionDriftException(RunId, Progression, "Driver command does not match WaitExecuted.");
        }

        var commandTimeout = CoerceTimeout(wait.TimeoutInSeconds);
        var recordedTimeout = CoerceTimeout(waitExecuted.TimeoutInSeconds);

        if (!TimeoutsMatch(commandTimeout, recordedTimeout))
        {
            throw new ExecutionDriftException(RunId, Progression, "Wait timeout duration mismatch during replay.");
        }

        var waitConditionSatisfied = await _driver.EvaluateWaitCondition().ConfigureAwait(false);

        if (waitExecuted.DidWait && !waitConditionSatisfied)
        {
            _currentCommand = wait;
            IsWaiting = true;
            return;
        }

        if (!waitExecuted.DidWait && waitConditionSatisfied)
        {
            CompleteCurrentCommand(_valueSerializer.Serialize(true));
            return;
        }

        throw new ExecutionDriftException(RunId, Progression, "Wait condition state mismatch during replay.");
    }

    private async Task ReplaySignalHandled(SignalHandledExecutionEvent signalHandled)
    {
        await _driver.InvokeSignalHandler(signalHandled.Channel, signalHandled.Payload).ConfigureAwait(false);

        if (IsWaiting && await _driver.EvaluateWaitCondition().ConfigureAwait(false))
        {
            CompleteCurrentCommand(_valueSerializer.Serialize(true));
            IsWaiting = false;
        }

        ++InboxCursor;
    }

    private void ReplayWaitTimeoutHandled(WaitTimeoutHandledExecutionEvent waitTimeoutHandled)
    {
        if (IsWaiting && waitTimeoutHandled.Progression == Progression)
        {
            CompleteCurrentCommand(_valueSerializer.Serialize(false));
            IsWaiting = false;
        }

        ++InboxCursor;
    }

    private async Task ReplayExecutionCompleted()
    {
        if (IsWaiting)
        {
            throw new ExecutionDriftException(RunId, Progression, "Encountered ExecutionCompleted while waiting.");
        }

        var advancement = await _driver.Advance(_previousOutcome).ConfigureAwait(false);

        if (advancement.Status != WorkflowDriverAdvancement.AdvancementStatus.Completed)
        {
            throw new ExecutionDriftException(RunId, Progression, "Driver did not complete as recorded.");
        }

        Result = await _driver.RetrieveResult().ConfigureAwait(false);
        Status = RunExecutionStatus.Completed;
    }

    private async Task ReplayExecutionFailed(ExecutionFailedExecutionEvent executionFailed)
    {
        if (IsWaiting)
        {
            throw new ExecutionDriftException(RunId, Progression, "Encountered ExecutionFailed while waiting.");
        }

        var advancement = await _driver.Advance(_previousOutcome).ConfigureAwait(false);

        if (advancement.Status != WorkflowDriverAdvancement.AdvancementStatus.Failed)
        {
            throw new ExecutionDriftException(RunId, Progression, "Driver did not fail as recorded.");
        }

        FailureMessage = executionFailed.FailureMessage;
        Status = RunExecutionStatus.Failed;
    }

    #endregion

    #region Advance

    /// <summary>
    /// Advances orchestration execution up to <paramref name="maxAdvancements"/> steps,
    /// an unsatisfied wait, workflow termination, or a transient environment failure.
    /// </summary>
    public async Task<RunAdvancement> Advance(int maxAdvancements)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxAdvancements);

        EnsurePhase(ExecutorPhase.Ready);

        if (Status == RunExecutionStatus.Completed)
        {
            return RunAdvancement.Completed(0);
        }

        if (Status == RunExecutionStatus.Failed)
        {
            return RunAdvancement.Failed(0);
        }

        var baseline = _pendingExecutionEvents.Count;
        var doneAdvancements = 0;

        while (doneAdvancements < maxAdvancements)
        {
            var (status, transientFailure) = await AdvanceOne().ConfigureAwait(false);
            doneAdvancements = _pendingExecutionEvents.Count - baseline;

            switch (status)
            {
                case RunAdvancementStatus.Progressible:
                    break;

                case RunAdvancementStatus.Waiting:
                    return RunAdvancement.Waiting(doneAdvancements);

                case RunAdvancementStatus.Completed:
                    return RunAdvancement.Completed(doneAdvancements);

                case RunAdvancementStatus.Failed:
                    return RunAdvancement.Failed(doneAdvancements);

                case RunAdvancementStatus.TransientlyFailed:
                    return RunAdvancement.TransientlyFailed(doneAdvancements, transientFailure ?? "Environment invocation failed transiently.");
            }
        }

        return RunAdvancement.Progressible(doneAdvancements);
    }

    private async Task<(RunAdvancementStatus Status, string? TransientFailure)> AdvanceOne()
    {
        if (IsWaiting)
        {
            return (RunAdvancementStatus.Waiting, null);
        }

        if (_currentCommand is null)
        {
            var terminalStatus = await SerializeDriverAccess(ExecutorPhase.Ready, async () =>
            {
                var advancement = await _driver.Advance(_previousOutcome).ConfigureAwait(false);

                switch (advancement.Status)
                {
                    case WorkflowDriverAdvancement.AdvancementStatus.Progressed:
                        _currentCommand = advancement.Command ?? throw new InvalidOperationException("Driver returned Progressed with a null command.");
                        return (RunAdvancementStatus?)null;

                    case WorkflowDriverAdvancement.AdvancementStatus.Completed:
                        Result = await _driver.RetrieveResult().ConfigureAwait(false);
                        Status = RunExecutionStatus.Completed;
                        _pendingExecutionEvents.Add(new ExecutionCompletedExecutionEvent());
                        return RunAdvancementStatus.Completed;

                    case WorkflowDriverAdvancement.AdvancementStatus.Failed:
                        var failureMessage = advancement.Failure?.Message ?? "Workflow failed without an exception.";
                        FailureMessage = failureMessage;
                        Status = RunExecutionStatus.Failed;
                        _pendingExecutionEvents.Add(new ExecutionFailedExecutionEvent
                        {
                            FailureMessage = failureMessage
                        });
                        return RunAdvancementStatus.Failed;

                    default:
                        throw new InvalidOperationException($"Unsupported driver advancement status: {advancement.Status}.");
                }
            }).ConfigureAwait(false);

            if (terminalStatus.HasValue)
            {
                return (terminalStatus.Value, null);
            }
        }

        switch (_currentCommand)
        {
            case InvokeActionDriverCommand invokeAction:
                ActionInvocationResult actionResult;

                try
                {
                    actionResult = await _environment.InvokeAction(invokeAction.ActionName, invokeAction.Payload, _shutdownToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (_shutdownToken.IsCancellationRequested)
                {
                    throw new ExecutionShutdownException();
                }

                if (!actionResult.IsSuccessful)
                {
                    return (RunAdvancementStatus.TransientlyFailed, actionResult.FailureMessage ?? "Action invocation failed transiently.");
                }

                if (actionResult.Outcome is null)
                {
                    await FaultSynchronized().ConfigureAwait(false);
                    throw new InvalidOperationException("Environment returned a successful action result with a null outcome.");
                }

                CompleteCurrentCommand(actionResult.Outcome);

                _pendingExecutionEvents.Add(new ActionInvokedExecutionEvent
                {
                    ActionName = invokeAction.ActionName,
                    Outcome = actionResult.Outcome,
                    Checksum = Crc32.HashToUInt32(invokeAction.Payload)
                });

                return (RunAdvancementStatus.Progressible, null);

            case WaitDriverCommand wait:
                var timeoutInSeconds = CoerceTimeout(wait.TimeoutInSeconds);

                var waitConditionSatisfied = await SerializeDriverAccess(ExecutorPhase.Ready, () => _driver.EvaluateWaitCondition()).ConfigureAwait(false);

                if (waitConditionSatisfied)
                {
                    CompleteCurrentCommand(_valueSerializer.Serialize(true));
                    _pendingExecutionEvents.Add(new WaitExecutedExecutionEvent
                    {
                        DidWait = false,
                        TimeoutInSeconds = timeoutInSeconds
                    });

                    return (RunAdvancementStatus.Progressible, null);
                }

                if (timeoutInSeconds.HasValue)
                {
                    WaitTimeoutRegistrationResult registrationResult;

                    try
                    {
                        registrationResult = await _environment.RegisterWaitTimeout(RunId, Progression, timeoutInSeconds.Value, _shutdownToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (_shutdownToken.IsCancellationRequested)
                    {
                        throw new ExecutionShutdownException();
                    }

                    if (!registrationResult.IsSuccessful)
                    {
                        return (RunAdvancementStatus.TransientlyFailed, registrationResult.FailureMessage ?? "Wait timeout registration failed transiently.");
                    }
                }

                IsWaiting = true;
                _pendingExecutionEvents.Add(new WaitExecutedExecutionEvent
                {
                    DidWait = true,
                    TimeoutInSeconds = timeoutInSeconds
                });

                return (RunAdvancementStatus.Waiting, null);

            default:
                await FaultSynchronized().ConfigureAwait(false);
                throw new InvalidOperationException($"Unsupported driver command type: {_currentCommand?.GetType().Name ?? "null"}.");
        }
    }

    #endregion

    #region Notifications

    /// <summary>
    /// Processes an ordered slice of notifications against the current workflow state without external side effects.
    /// </summary>
    public async Task HandleNotifications(IEnumerable<INotification> notifications)
    {
        ArgumentNullException.ThrowIfNull(notifications);

        EnsurePhase(ExecutorPhase.Ready);

        if (Status != RunExecutionStatus.Running)
        {
            throw new InvalidOperationException($"Cannot handle notifications when run status is {Status}.");
        }

        foreach (var notification in notifications)
        {
            ArgumentNullException.ThrowIfNull(notification);

            await SerializeDriverAccess(ExecutorPhase.Ready, async () =>
            {
                await HandleSingleNotification(notification).ConfigureAwait(false);
            }).ConfigureAwait(false);
        }
    }

    private async Task HandleSingleNotification(INotification notification)
    {
        switch (notification)
        {
            case SignalNotification signal:
                await _driver.InvokeSignalHandler(signal.Channel, signal.Payload).ConfigureAwait(false);

                if (IsWaiting && await _driver.EvaluateWaitCondition().ConfigureAwait(false))
                {
                    CompleteCurrentCommand(_valueSerializer.Serialize(true));
                    IsWaiting = false;
                }

                _pendingExecutionEvents.Add(new SignalHandledExecutionEvent
                {
                    Channel = signal.Channel,
                    Payload = signal.Payload
                });

                break;

            case WaitTimeoutNotification waitTimeout:
                if (IsWaiting && Progression == waitTimeout.Progression)
                {
                    CompleteCurrentCommand(_valueSerializer.Serialize(false));
                    IsWaiting = false;
                }

                _pendingExecutionEvents.Add(new WaitTimeoutHandledExecutionEvent
                {
                    Progression = waitTimeout.Progression
                });

                break;

            default:
                throw new InvalidOperationException($"Unsupported notification type: {notification.GetType().Name}.");
        }

        ++InboxCursor;
    }

    #endregion

    #region Lifecycle & Helpers

    /// <summary>
    /// Clears accumulated uncommitted events after the caller successfully commits them to persistent storage.
    /// </summary>
    public void ClearPendingExecutionEvents()
    {
        EnsurePhase(ExecutorPhase.Ready);
        _pendingExecutionEvents.Clear();
    }

    /// <summary>
    /// Transitions the executor to <see cref="ExecutorPhase.ShutDown"/>, cancels in-flight environment requests,
    /// and shuts down the underlying workflow driver. Safe to invoke concurrently and idempotently.
    /// </summary>
    public async Task Shutdown()
    {
        Task shutdownTask;

        // ReSharper disable once MethodSupportsCancellation
        await _driverGate.WaitAsync().ConfigureAwait(false);

        try
        {
            if (_shutdownTask is not null)
            {
                shutdownTask = _shutdownTask;
            }
            else
            {
                Phase = ExecutorPhase.ShutDown;
                shutdownTask = ShutdownCore();
                _shutdownTask = shutdownTask;
            }
        }
        finally
        {
            _driverGate.Release();
        }

        await shutdownTask.ConfigureAwait(false);
    }

    private async Task ShutdownCore()
    {
        await _shutdownTokenSource.CancelAsync().ConfigureAwait(false);
        await _driver.Shutdown().ConfigureAwait(false);
    }

    private void CompleteCurrentCommand(byte[] outcome)
    {
        _previousOutcome = outcome;
        _currentCommand = null;
        ++Progression;
    }

    private async Task SerializeDriverAccess(ExecutorPhase expectedPhase, Func<Task> action)
    {
        // ReSharper disable once MethodSupportsCancellation
        await _driverGate.WaitAsync().ConfigureAwait(false);

        try
        {
            EnsurePhase(expectedPhase);
            await action().ConfigureAwait(false);
        }
        catch (ExecutionShutdownException)
        {
            throw;
        }
        catch
        {
            FaultUnsafe();
            throw;
        }
        finally
        {
            _driverGate.Release();
        }
    }

    private async Task<TValue> SerializeDriverAccess<TValue>(ExecutorPhase expectedPhase, Func<Task<TValue>> action)
    {
        // ReSharper disable once MethodSupportsCancellation
        await _driverGate.WaitAsync().ConfigureAwait(false);

        try
        {
            EnsurePhase(expectedPhase);
            return await action().ConfigureAwait(false);
        }
        catch (ExecutionShutdownException)
        {
            throw;
        }
        catch
        {
            FaultUnsafe();
            throw;
        }
        finally
        {
            _driverGate.Release();
        }
    }

    private async Task FaultSynchronized()
    {
        // ReSharper disable once MethodSupportsCancellation
        await _driverGate.WaitAsync().ConfigureAwait(false);

        try
        {
            FaultUnsafe();
        }
        finally
        {
            _driverGate.Release();
        }
    }

    private void FaultUnsafe()
    {
        if (Phase != ExecutorPhase.ShutDown)
        {
            Phase = ExecutorPhase.Faulted;
        }
    }

    private void EnsurePhase(ExecutorPhase expectedPhase)
    {
        if (Phase == expectedPhase)
        {
            return;
        }

        throw Phase switch
        {
            ExecutorPhase.ShutDown => new ExecutionShutdownException(),
            ExecutorPhase.Faulted => new InvalidOperationException("The workflow run executor is faulted."),
            ExecutorPhase.Replaying => new InvalidOperationException("Replay must be completed before executing."),
            ExecutorPhase.Ready => new InvalidOperationException("Replay has already completed."),
            _ => new InvalidOperationException($"Unexpected executor phase: {Phase}.")
        };
    }

    private static double? CoerceTimeout(double? value)
    {
        if (value.HasValue && (double.IsNaN(value.Value) || double.IsInfinity(value.Value)))
        {
            return null;
        }

        return value;
    }

    private static bool TimeoutsMatch(double? left, double? right)
    {
        if (!left.HasValue || !right.HasValue)
        {
            return !left.HasValue && !right.HasValue;
        }

        return Math.Abs(left.Value - right.Value) < TimeoutComparisonTolerance;
    }

    #endregion
}

/// <summary>
/// Lifecycle phase of an in-memory <see cref="WorkflowRunExecutor"/> instance.
/// </summary>
public enum ExecutorPhase
{
    Replaying,
    Ready,
    Faulted,
    ShutDown
}

/// <summary>
/// Execution status of the workflow run observed inside <see cref="WorkflowRunExecutor"/>.
/// </summary>
public enum RunExecutionStatus
{
    Running,
    Completed,
    Failed
}

/// <summary>
/// Outcome classification of an <see cref="WorkflowRunExecutor.Advance"/> invocation.
/// </summary>
public enum RunAdvancementStatus
{
    Progressible,
    Waiting,
    Completed,
    Failed,
    TransientlyFailed
}

/// <summary>
/// Summarizes one bounded <see cref="WorkflowRunExecutor.Advance"/> call.
/// </summary>
public readonly struct RunAdvancement
{
    public readonly RunAdvancementStatus Status;

    public readonly int DoneAdvancements;

    public readonly string? TransientFailure;

    private RunAdvancement(RunAdvancementStatus status, int doneAdvancements, string? transientFailure)
    {
        Status = status;
        DoneAdvancements = doneAdvancements;
        TransientFailure = transientFailure;
    }

    public static RunAdvancement Progressible(int doneAdvancements)
    {
        return new RunAdvancement(RunAdvancementStatus.Progressible, doneAdvancements, null);
    }

    public static RunAdvancement Waiting(int doneAdvancements)
    {
        return new RunAdvancement(RunAdvancementStatus.Waiting, doneAdvancements, null);
    }

    public static RunAdvancement Completed(int doneAdvancements)
    {
        return new RunAdvancement(RunAdvancementStatus.Completed, doneAdvancements, null);
    }

    public static RunAdvancement Failed(int doneAdvancements)
    {
        return new RunAdvancement(RunAdvancementStatus.Failed, doneAdvancements, null);
    }

    public static RunAdvancement TransientlyFailed(int doneAdvancements, string transientFailure)
    {
        ArgumentNullException.ThrowIfNull(transientFailure);
        return new RunAdvancement(RunAdvancementStatus.TransientlyFailed, doneAdvancements, transientFailure);
    }
}
