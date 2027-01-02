using System.IO.Hashing;
using Graphene.Core.Execution.Abstractions;
using Graphene.Core.Execution.Exceptions;
using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution;

/// <summary>
/// Executes a single workflow run in memory by replaying execution history, driving bounded advancement, and applying asynchronous notifications.
/// </summary>
/// <remarks>
/// Callers must serialize all invocations other than <see cref="Shutdown"/>; <see cref="Shutdown"/> is thread-safe and idempotent.
/// Returning <see cref="RunReplayStatus.Drifted"/>, <see cref="RunReplayStatus.Faulted"/>, <see cref="RunAdvancementStatus.Faulted"/>, or <see cref="RunNotificationHandlingStatus.Faulted"/> transitions the executor to <see cref="ExecutorPhase.Faulted"/>: observable properties remain readable for inspection and clean-prefix persistence, all subsequent calls other than <see cref="Shutdown"/> throw <see cref="InvalidOperationException"/>, and callers must still call <see cref="Shutdown"/> to release driver resources.
/// On <see cref="RunAdvancementStatus.TransientlyFailed"/>, <see cref="RunReplayStatus.Drifted"/>, or any <c>Faulted</c> result, observable state and <see cref="PendingExecutionEvents"/> reflect strictly the steps or notifications that completed cleanly.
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

    private volatile ExecutorPhase _phase;
    private Task? _shutdownTask;

    private byte[]? _previousOutcome;
    private IDriverCommand? _currentCommand;

    public Guid RunId { get; }

    public Guid? ParentRunId { get; }

    public ExecutorPhase Phase => _phase;

    public RunExecutionStatus Status { get; private set; }

    public bool IsWaiting { get; private set; }

    public byte[]? Result { get; private set; }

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
        _phase = ExecutorPhase.Replaying;
        Status = RunExecutionStatus.Running;
    }

    #region Replay

    /// <summary>
    /// Replays a contiguous segment of historical execution events prior to completing replay.
    /// </summary>
    /// <returns>The replay outcome; drift or internal technical failures transition the executor to <see cref="ExecutorPhase.Faulted"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="executionEvents"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="executionEvents"/> contains a <see langword="null"/> element, an unsupported event type, or an event with <see langword="null"/> required fields.</exception>
    /// <exception cref="InvalidOperationException">The executor is not in <see cref="ExecutorPhase.Replaying"/> (including <see cref="ExecutorPhase.Faulted"/>).</exception>
    /// <exception cref="ExecutionShutdownException">The executor has shut down.</exception>
    public async Task<RunReplayResult> ReplaySegment(IReadOnlyList<IExecutionEvent> executionEvents)
    {
        ValidateExecutionEvents(executionEvents);
        EnsurePhase(ExecutorPhase.Replaying);
        return await ReplaySegmentCore(executionEvents).ConfigureAwait(false);
    }

    /// <summary>
    /// Marks historical replay complete and transitions the executor to <see cref="ExecutorPhase.Ready"/>.
    /// </summary>
    /// <exception cref="InvalidOperationException">The executor is not in <see cref="ExecutorPhase.Replaying"/> (including <see cref="ExecutorPhase.Faulted"/>).</exception>
    /// <exception cref="ExecutionShutdownException">The executor has shut down.</exception>
    public void CompleteReplay()
    {
        // ReSharper disable once MethodSupportsCancellation
        _driverGate.Wait();

        try
        {
            EnsurePhase(ExecutorPhase.Replaying);
            _phase = ExecutorPhase.Ready;
        }
        finally
        {
            _driverGate.Release();
        }
    }

    /// <summary>
    /// Replays all historical execution events and transitions to <see cref="ExecutorPhase.Ready"/> when replay succeeds.
    /// </summary>
    /// <returns>The replay outcome; drift or internal technical failures transition the executor to <see cref="ExecutorPhase.Faulted"/> without transitioning to <see cref="ExecutorPhase.Ready"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="executionEvents"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="executionEvents"/> contains a <see langword="null"/> element, an unsupported event type, or an event with <see langword="null"/> required fields.</exception>
    /// <exception cref="InvalidOperationException">The executor is not in <see cref="ExecutorPhase.Replaying"/> (including <see cref="ExecutorPhase.Faulted"/>).</exception>
    /// <exception cref="ExecutionShutdownException">The executor has shut down.</exception>
    public async Task<RunReplayResult> Replay(IReadOnlyList<IExecutionEvent> executionEvents)
    {
        ValidateExecutionEvents(executionEvents);
        EnsurePhase(ExecutorPhase.Replaying);

        var replayResult = await ReplaySegmentCore(executionEvents).ConfigureAwait(false);

        if (replayResult.Status != RunReplayStatus.Succeeded)
        {
            return replayResult;
        }

        // ReSharper disable once MethodSupportsCancellation
        await _driverGate.WaitAsync().ConfigureAwait(false);

        try
        {
            EnsurePhase(ExecutorPhase.Replaying);
            _phase = ExecutorPhase.Ready;
        }
        finally
        {
            _driverGate.Release();
        }

        return RunReplayResult.Succeeded();
    }

    private async Task<RunReplayResult> ReplaySegmentCore(IReadOnlyList<IExecutionEvent> executionEvents)
    {
        for (var i = 0; i < executionEvents.Count; ++i)
        {
            var executionEvent = executionEvents[i];

            var driverCallResult = await SerializeDriverAccess(ExecutorPhase.Replaying, () => ReplaySingleEvent(executionEvent)).ConfigureAwait(false);

            if (!driverCallResult.IsSuccessful)
            {
                return RunReplayResult.Faulted(driverCallResult.Fault!);
            }

            if (driverCallResult.Value.IsDrifted)
            {
                return RunReplayResult.Drifted(driverCallResult.Value.DriftReason!);
            }
        }

        return RunReplayResult.Succeeded();
    }

    private async Task<ReplayStepResult> ReplaySingleEvent(IExecutionEvent executionEvent)
    {
        if (Status != RunExecutionStatus.Running)
        {
            return Drift("Execution events exist after termination.");
        }

        return executionEvent switch
        {
            ActionInvokedExecutionEvent actionInvoked => await ReplayActionInvoked(actionInvoked).ConfigureAwait(false),
            WaitExecutedExecutionEvent waitExecuted => await ReplayWaitExecuted(waitExecuted).ConfigureAwait(false),
            SignalHandledExecutionEvent signalHandled => await ReplaySignalHandled(signalHandled).ConfigureAwait(false),
            WaitTimeoutHandledExecutionEvent waitTimeoutHandled => ReplayWaitTimeoutHandled(waitTimeoutHandled),
            ExecutionCompletedExecutionEvent => await ReplayExecutionCompleted().ConfigureAwait(false),
            _ => throw new InvalidOperationException($"Unsupported execution event type: {executionEvent.GetType().Name}.")
        };
    }

    private async Task<ReplayStepResult> ReplayActionInvoked(ActionInvokedExecutionEvent actionInvoked)
    {
        if (IsWaiting)
        {
            return Drift("Encountered ActionInvoked while waiting.");
        }

        var driverAdvancementResult = await _driver.Advance(_previousOutcome).ConfigureAwait(false);

        switch (driverAdvancementResult.Status)
        {
            case WorkflowDriverAdvancementResult.AdvancementStatus.Progressed:
                var command = ValidateDriverCommand(driverAdvancementResult.Command);

                if (command is not InvokeActionDriverCommand invokeAction)
                {
                    return Drift("Driver command does not match ActionInvoked.");
                }

                if (invokeAction.ActionName != actionInvoked.ActionName)
                {
                    return Drift("Action name mismatch during replay.");
                }

                if (Crc32.HashToUInt32(invokeAction.Payload) != actionInvoked.Checksum)
                {
                    return Drift("Action payload checksum mismatch during replay.");
                }

                CompleteCurrentCommand(actionInvoked.Outcome);
                return ReplayStepResult.Succeeded();

            case WorkflowDriverAdvancementResult.AdvancementStatus.Completed:
                return Drift("Driver terminated before matching ActionInvoked.");

            default:
                throw new InvalidOperationException($"Unsupported driver advancement status: {driverAdvancementResult.Status}.");
        }
    }

    private async Task<ReplayStepResult> ReplayWaitExecuted(WaitExecutedExecutionEvent waitExecuted)
    {
        if (IsWaiting)
        {
            return Drift("Encountered WaitExecuted while waiting.");
        }

        var driverAdvancementResult = await _driver.Advance(_previousOutcome).ConfigureAwait(false);

        switch (driverAdvancementResult.Status)
        {
            case WorkflowDriverAdvancementResult.AdvancementStatus.Progressed:
                var command = ValidateDriverCommand(driverAdvancementResult.Command);

                if (command is not WaitDriverCommand wait)
                {
                    return Drift("Driver command does not match WaitExecuted.");
                }

                var commandTimeout = CoerceTimeout(wait.TimeoutInSeconds);
                var recordedTimeout = CoerceTimeout(waitExecuted.TimeoutInSeconds);

                if (!TimeoutsMatch(commandTimeout, recordedTimeout))
                {
                    return Drift("Wait timeout duration mismatch during replay.");
                }

                var waitConditionSatisfied = await _driver.EvaluateWaitCondition().ConfigureAwait(false);

                if (waitExecuted.DidWait && !waitConditionSatisfied)
                {
                    _currentCommand = wait;
                    IsWaiting = true;
                    return ReplayStepResult.Succeeded();
                }

                if (!waitExecuted.DidWait && waitConditionSatisfied)
                {
                    var waitOutcome = SerializeValue(true);
                    CompleteCurrentCommand(waitOutcome);
                    return ReplayStepResult.Succeeded();
                }

                return Drift("Wait condition state mismatch during replay.");

            case WorkflowDriverAdvancementResult.AdvancementStatus.Completed:
                return Drift("Driver terminated before matching WaitExecuted.");

            default:
                throw new InvalidOperationException($"Unsupported driver advancement status: {driverAdvancementResult.Status}.");
        }
    }

    private async Task<ReplayStepResult> ReplaySignalHandled(SignalHandledExecutionEvent signalHandled)
    {
        await _driver.InvokeSignalHandler(signalHandled.Channel, signalHandled.Payload).ConfigureAwait(false);

        byte[]? waitOutcome = null;

        if (IsWaiting && await _driver.EvaluateWaitCondition().ConfigureAwait(false))
        {
            waitOutcome = SerializeValue(true);
        }

        if (waitOutcome is not null)
        {
            CompleteCurrentCommand(waitOutcome);
            IsWaiting = false;
        }

        ++InboxCursor;
        return ReplayStepResult.Succeeded();
    }

    private ReplayStepResult ReplayWaitTimeoutHandled(WaitTimeoutHandledExecutionEvent waitTimeoutHandled)
    {
        byte[]? waitOutcome = null;

        if (IsWaiting && waitTimeoutHandled.Progression == Progression)
        {
            waitOutcome = SerializeValue(false);
        }

        if (waitOutcome is not null)
        {
            CompleteCurrentCommand(waitOutcome);
            IsWaiting = false;
        }

        ++InboxCursor;
        return ReplayStepResult.Succeeded();
    }

    private async Task<ReplayStepResult> ReplayExecutionCompleted()
    {
        if (IsWaiting)
        {
            return Drift("Encountered ExecutionCompleted while waiting.");
        }

        var driverAdvancementResult = await _driver.Advance(_previousOutcome).ConfigureAwait(false);

        switch (driverAdvancementResult.Status)
        {
            case WorkflowDriverAdvancementResult.AdvancementStatus.Progressed:
                ValidateDriverCommand(driverAdvancementResult.Command);
                return Drift("Driver did not complete as recorded.");

            case WorkflowDriverAdvancementResult.AdvancementStatus.Completed:
                var runResult = await _driver.RetrieveResult().ConfigureAwait(false) ?? throw new InvalidOperationException("Workflow driver returned a null result.");
                Result = runResult;
                Status = RunExecutionStatus.Completed;
                return ReplayStepResult.Succeeded();

            default:
                throw new InvalidOperationException($"Unsupported driver advancement status: {driverAdvancementResult.Status}.");
        }
    }

    #endregion

    #region Advance

    /// <summary>
    /// Advances orchestration execution up to <paramref name="maxAdvancements"/> steps, an unsatisfied wait, run completion, a transient environmental failure, or an internal technical failure.
    /// </summary>
    /// <returns>The advancement outcome and the number of steps completed cleanly during this call.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxAdvancements"/> is zero or negative.</exception>
    /// <exception cref="InvalidOperationException">The executor is not in <see cref="ExecutorPhase.Ready"/> (including <see cref="ExecutorPhase.Faulted"/>).</exception>
    /// <exception cref="ExecutionShutdownException">The executor has shut down or shuts down during execution.</exception>
    public async Task<RunAdvancementResult> Advance(int maxAdvancements)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxAdvancements);
        EnsurePhase(ExecutorPhase.Ready);

        if (Status == RunExecutionStatus.Completed)
        {
            return RunAdvancementResult.Completed(0);
        }

        var baseline = _pendingExecutionEvents.Count;
        var advancedCount = 0;

        while (advancedCount < maxAdvancements)
        {
            var stepResult = await AdvanceOne().ConfigureAwait(false);
            advancedCount = _pendingExecutionEvents.Count - baseline;

            switch (stepResult.Status)
            {
                case RunAdvancementStatus.Progressible:
                    break;

                case RunAdvancementStatus.Waiting:
                    return RunAdvancementResult.Waiting(advancedCount);

                case RunAdvancementStatus.Completed:
                    return RunAdvancementResult.Completed(advancedCount);

                case RunAdvancementStatus.TransientlyFailed:
                    return RunAdvancementResult.TransientlyFailed(advancedCount, stepResult.TransientFailure!);

                case RunAdvancementStatus.Faulted:
                    return RunAdvancementResult.Faulted(advancedCount, stepResult.Fault!);
            }
        }

        return RunAdvancementResult.Progressible(advancedCount);
    }

    private async Task<AdvanceStepResult> AdvanceOne()
    {
        if (IsWaiting)
        {
            return AdvanceStepResult.Waiting();
        }

        if (_currentCommand is null)
        {
            var driverCallResult = await SerializeDriverAccess(ExecutorPhase.Ready, async () =>
            {
                var driverAdvancementResult = await _driver.Advance(_previousOutcome).ConfigureAwait(false);

                switch (driverAdvancementResult.Status)
                {
                    case WorkflowDriverAdvancementResult.AdvancementStatus.Progressed:
                        _currentCommand = ValidateDriverCommand(driverAdvancementResult.Command);
                        return false;

                    case WorkflowDriverAdvancementResult.AdvancementStatus.Completed:
                        var runResult = await _driver.RetrieveResult().ConfigureAwait(false) ?? throw new InvalidOperationException("Workflow driver returned a null result.");
                        Result = runResult;
                        Status = RunExecutionStatus.Completed;
                        _pendingExecutionEvents.Add(new ExecutionCompletedExecutionEvent());
                        return true;

                    default:
                        throw new InvalidOperationException($"Unsupported driver advancement status: {driverAdvancementResult.Status}.");
                }
            }).ConfigureAwait(false);

            if (!driverCallResult.IsSuccessful)
            {
                return AdvanceStepResult.Faulted(driverCallResult.Fault!);
            }

            if (driverCallResult.Value)
            {
                return AdvanceStepResult.Completed();
            }
        }

        switch (_currentCommand)
        {
            case InvokeActionDriverCommand invokeAction:
                ActionInvocationResult actionInvocationResult;

                try
                {
                    actionInvocationResult = await _environment.InvokeAction(invokeAction.ActionName, invokeAction.Payload, _shutdownToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (_shutdownToken.IsCancellationRequested)
                {
                    throw new ExecutionShutdownException();
                }
                catch (Exception exception) when (IsCatchableFault(exception))
                {
                    await FaultOrThrowIfShutDown().ConfigureAwait(false);
                    return AdvanceStepResult.Faulted(exception);
                }

                if (_phase == ExecutorPhase.ShutDown)
                {
                    throw new ExecutionShutdownException();
                }

                if (!actionInvocationResult.IsSuccessful)
                {
                    return AdvanceStepResult.TransientlyFailed(actionInvocationResult.FailureMessage ?? "Action invocation failed transiently.");
                }

                if (actionInvocationResult.Outcome is null)
                {
                    var fault = new InvalidOperationException("Execution environment returned a successful action invocation result with a null outcome.");
                    await FaultOrThrowIfShutDown().ConfigureAwait(false);
                    return AdvanceStepResult.Faulted(fault);
                }

                CompleteCurrentCommand(actionInvocationResult.Outcome);

                _pendingExecutionEvents.Add(new ActionInvokedExecutionEvent
                {
                    ActionName = invokeAction.ActionName,
                    Outcome = actionInvocationResult.Outcome,
                    Checksum = Crc32.HashToUInt32(invokeAction.Payload)
                });

                return AdvanceStepResult.Progressible();

            case WaitDriverCommand wait:
                var timeoutInSeconds = CoerceTimeout(wait.TimeoutInSeconds);

                var driverCallResult = await SerializeDriverAccess(ExecutorPhase.Ready, async () =>
                {
                    var waitConditionSatisfied = await _driver.EvaluateWaitCondition().ConfigureAwait(false);
                    return waitConditionSatisfied ? SerializeValue(true) : null;
                }).ConfigureAwait(false);

                if (!driverCallResult.IsSuccessful)
                {
                    return AdvanceStepResult.Faulted(driverCallResult.Fault!);
                }

                if (driverCallResult.Value is { } waitOutcome)
                {
                    CompleteCurrentCommand(waitOutcome);
                    _pendingExecutionEvents.Add(new WaitExecutedExecutionEvent
                    {
                        DidWait = false,
                        TimeoutInSeconds = timeoutInSeconds
                    });

                    return AdvanceStepResult.Progressible();
                }

                if (timeoutInSeconds.HasValue)
                {
                    WaitTimeoutRegistrationResult timeoutRegistrationResult;

                    try
                    {
                        timeoutRegistrationResult = await _environment.RegisterWaitTimeout(RunId, Progression, timeoutInSeconds.Value, _shutdownToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (_shutdownToken.IsCancellationRequested)
                    {
                        throw new ExecutionShutdownException();
                    }
                    catch (Exception exception) when (IsCatchableFault(exception))
                    {
                        await FaultOrThrowIfShutDown().ConfigureAwait(false);
                        return AdvanceStepResult.Faulted(exception);
                    }

                    if (_phase == ExecutorPhase.ShutDown)
                    {
                        throw new ExecutionShutdownException();
                    }

                    if (!timeoutRegistrationResult.IsSuccessful)
                    {
                        return AdvanceStepResult.TransientlyFailed(timeoutRegistrationResult.FailureMessage ?? "Wait timeout registration failed transiently.");
                    }
                }

                IsWaiting = true;
                _pendingExecutionEvents.Add(new WaitExecutedExecutionEvent
                {
                    DidWait = true,
                    TimeoutInSeconds = timeoutInSeconds
                });

                return AdvanceStepResult.Waiting();

            default:
                var unsupportedCommandFault = new InvalidOperationException($"Unsupported driver command type: {_currentCommand?.GetType().Name ?? "null"}.");
                await FaultOrThrowIfShutDown().ConfigureAwait(false);
                return AdvanceStepResult.Faulted(unsupportedCommandFault);
        }
    }

    #endregion

    #region Notifications

    /// <summary>
    /// Processes an ordered slice of notifications against the current workflow state without external side effects.
    /// </summary>
    /// <returns>The notification handling outcome; internal technical failures transition the executor to <see cref="ExecutorPhase.Faulted"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="notifications"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="notifications"/> contains a <see langword="null"/> element, an unsupported notification type, or a notification with <see langword="null"/> required fields.</exception>
    /// <exception cref="InvalidOperationException">The executor is not in <see cref="ExecutorPhase.Ready"/> (including <see cref="ExecutorPhase.Faulted"/>), or <see cref="Status"/> is not <see cref="RunExecutionStatus.Running"/>.</exception>
    /// <exception cref="ExecutionShutdownException">The executor has shut down.</exception>
    public async Task<RunNotificationHandlingResult> HandleNotifications(IReadOnlyList<INotification> notifications)
    {
        ValidateNotifications(notifications);
        EnsurePhase(ExecutorPhase.Ready);

        if (Status != RunExecutionStatus.Running)
        {
            throw new InvalidOperationException($"Cannot handle notifications when run status is {Status}.");
        }

        for (var i = 0; i < notifications.Count; ++i)
        {
            var notification = notifications[i];

            var driverCallResult = await SerializeDriverAccess(ExecutorPhase.Ready, () => HandleSingleNotification(notification)).ConfigureAwait(false);

            if (!driverCallResult.IsSuccessful)
            {
                return RunNotificationHandlingResult.Faulted(driverCallResult.Fault!);
            }
        }

        return RunNotificationHandlingResult.Succeeded();
    }

    private async Task HandleSingleNotification(INotification notification)
    {
        byte[]? waitOutcome = null;

        switch (notification)
        {
            case SignalNotification signal:
                await _driver.InvokeSignalHandler(signal.Channel, signal.Payload).ConfigureAwait(false);

                if (IsWaiting && await _driver.EvaluateWaitCondition().ConfigureAwait(false))
                {
                    waitOutcome = SerializeValue(true);
                }

                if (waitOutcome is not null)
                {
                    CompleteCurrentCommand(waitOutcome);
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
                    waitOutcome = SerializeValue(false);
                }

                if (waitOutcome is not null)
                {
                    CompleteCurrentCommand(waitOutcome);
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
    /// Clears accumulated uncommitted events after the caller persists them.
    /// </summary>
    /// <exception cref="InvalidOperationException">The executor is not in <see cref="ExecutorPhase.Ready"/> (including <see cref="ExecutorPhase.Faulted"/>).</exception>
    /// <exception cref="ExecutionShutdownException">The executor has shut down.</exception>
    public void ClearPendingExecutionEvents()
    {
        // ReSharper disable once MethodSupportsCancellation
        _driverGate.Wait();

        try
        {
            EnsurePhase(ExecutorPhase.Ready);
            _pendingExecutionEvents.Clear();
        }
        finally
        {
            _driverGate.Release();
        }
    }

    /// <summary>
    /// Transitions the executor to <see cref="ExecutorPhase.ShutDown"/>, cancels in-flight environment calls, and shuts down the underlying workflow driver. Safe to invoke concurrently and idempotently.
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
                _phase = ExecutorPhase.ShutDown;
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
        try
        {
            await _shutdownTokenSource.CancelAsync().ConfigureAwait(false);
        }
        finally
        {
            await _driver.Shutdown().ConfigureAwait(false);
        }
    }

    private void CompleteCurrentCommand(byte[] outcome)
    {
        _previousOutcome = outcome;
        _currentCommand = null;
        ++Progression;
    }

    private ReplayStepResult Drift(string driftReason)
    {
        FaultUnsafe();
        return ReplayStepResult.Drifted(driftReason);
    }

    private async Task<DriverCallResult> SerializeDriverAccess(ExecutorPhase expectedPhase, Func<Task> action)
    {
        // ReSharper disable once MethodSupportsCancellation
        await _driverGate.WaitAsync().ConfigureAwait(false);

        try
        {
            EnsurePhase(expectedPhase);

            try
            {
                await action().ConfigureAwait(false);
                return DriverCallResult.Succeeded();
            }
            catch (Exception exception) when (IsCatchableFault(exception))
            {
                FaultUnsafe();
                return DriverCallResult.Faulted(exception);
            }
        }
        finally
        {
            _driverGate.Release();
        }
    }

    private async Task<DriverCallResult<TValue>> SerializeDriverAccess<TValue>(ExecutorPhase expectedPhase, Func<Task<TValue>> action)
    {
        // ReSharper disable once MethodSupportsCancellation
        await _driverGate.WaitAsync().ConfigureAwait(false);

        try
        {
            EnsurePhase(expectedPhase);

            try
            {
                var value = await action().ConfigureAwait(false);
                return DriverCallResult<TValue>.Succeeded(value);
            }
            catch (Exception exception) when (IsCatchableFault(exception))
            {
                FaultUnsafe();
                return DriverCallResult<TValue>.Faulted(exception);
            }
        }
        finally
        {
            _driverGate.Release();
        }
    }

    private async Task FaultOrThrowIfShutDown()
    {
        // ReSharper disable once MethodSupportsCancellation
        await _driverGate.WaitAsync().ConfigureAwait(false);

        try
        {
            if (_phase == ExecutorPhase.ShutDown)
            {
                throw new ExecutionShutdownException();
            }

            _phase = ExecutorPhase.Faulted;
        }
        finally
        {
            _driverGate.Release();
        }
    }

    private void FaultUnsafe()
    {
        if (_phase != ExecutorPhase.ShutDown)
        {
            _phase = ExecutorPhase.Faulted;
        }
    }

    private void EnsurePhase(ExecutorPhase expectedPhase)
    {
        var phase = _phase;

        if (phase == expectedPhase)
        {
            return;
        }

        throw phase switch
        {
            ExecutorPhase.ShutDown => new ExecutionShutdownException(),
            ExecutorPhase.Faulted => new InvalidOperationException("The workflow run executor is faulted."),
            ExecutorPhase.Replaying => new InvalidOperationException("Replay must be completed before executing."),
            ExecutorPhase.Ready => new InvalidOperationException("Replay has already completed."),
            _ => new InvalidOperationException($"Unexpected executor phase: {phase}.")
        };
    }

    private byte[] SerializeValue<TValue>(TValue value)
    {
        return _valueSerializer.Serialize(value) ?? throw new InvalidOperationException($"Value serializer returned null for {typeof(TValue).Name}.");
    }

    private static bool IsCatchableFault(Exception exception)
    {
        return exception is not OutOfMemoryException;
    }

    private static IDriverCommand ValidateDriverCommand(IDriverCommand? command)
    {
        if (command is null)
        {
            throw new InvalidOperationException("Workflow driver returned Progressed with a null command.");
        }

        switch (command)
        {
            case InvokeActionDriverCommand invokeAction:
                if (invokeAction.ActionName is null)
                {
                    throw new InvalidOperationException("Workflow driver returned InvokeActionDriverCommand with a null ActionName.");
                }

                if (invokeAction.Payload is null)
                {
                    throw new InvalidOperationException("Workflow driver returned InvokeActionDriverCommand with a null Payload.");
                }

                return invokeAction;

            case WaitDriverCommand wait:
                return wait;

            default:
                throw new InvalidOperationException($"Unsupported driver command type: {command.GetType().Name}.");
        }
    }

    private static void ValidateExecutionEvents(IReadOnlyList<IExecutionEvent> executionEvents)
    {
        ArgumentNullException.ThrowIfNull(executionEvents);

        for (var i = 0; i < executionEvents.Count; ++i)
        {
            var executionEvent = executionEvents[i];

            if (executionEvent is null)
            {
                throw new ArgumentException($"Execution event at index {i} is null.", nameof(executionEvents));
            }

            switch (executionEvent)
            {
                case ActionInvokedExecutionEvent actionInvoked:
                    if (actionInvoked.ActionName is null)
                    {
                        throw new ArgumentException($"ActionInvokedExecutionEvent at index {i} has a null ActionName.", nameof(executionEvents));
                    }

                    if (actionInvoked.Outcome is null)
                    {
                        throw new ArgumentException($"ActionInvokedExecutionEvent at index {i} has a null Outcome.", nameof(executionEvents));
                    }

                    break;

                case SignalHandledExecutionEvent signalHandled:
                    if (signalHandled.Channel is null)
                    {
                        throw new ArgumentException($"SignalHandledExecutionEvent at index {i} has a null Channel.", nameof(executionEvents));
                    }

                    if (signalHandled.Payload is null)
                    {
                        throw new ArgumentException($"SignalHandledExecutionEvent at index {i} has a null Payload.", nameof(executionEvents));
                    }

                    break;

                case WaitExecutedExecutionEvent:
                case WaitTimeoutHandledExecutionEvent:
                case ExecutionCompletedExecutionEvent:
                    break;

                default:
                    throw new ArgumentException($"Unsupported execution event type at index {i}: {executionEvent.GetType().Name}.", nameof(executionEvents));
            }
        }
    }

    private static void ValidateNotifications(IReadOnlyList<INotification> notifications)
    {
        ArgumentNullException.ThrowIfNull(notifications);

        for (var i = 0; i < notifications.Count; ++i)
        {
            var notification = notifications[i];

            if (notification is null)
            {
                throw new ArgumentException($"Notification at index {i} is null.", nameof(notifications));
            }

            switch (notification)
            {
                case SignalNotification signal:
                    if (signal.Channel is null)
                    {
                        throw new ArgumentException($"SignalNotification at index {i} has a null Channel.", nameof(notifications));
                    }

                    if (signal.Payload is null)
                    {
                        throw new ArgumentException($"SignalNotification at index {i} has a null Payload.", nameof(notifications));
                    }

                    break;

                case WaitTimeoutNotification:
                    break;

                default:
                    throw new ArgumentException($"Unsupported notification type at index {i}: {notification.GetType().Name}.", nameof(notifications));
            }
        }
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

    private readonly struct DriverCallResult
    {
        public readonly bool IsSuccessful;

        public readonly Exception? Fault;

        private DriverCallResult(bool isSuccessful, Exception? fault)
        {
            IsSuccessful = isSuccessful;
            Fault = fault;
        }

        public static DriverCallResult Succeeded()
        {
            return new DriverCallResult(true, null);
        }

        public static DriverCallResult Faulted(Exception fault)
        {
            return new DriverCallResult(false, fault);
        }
    }

    private readonly struct DriverCallResult<TValue>
    {
        public readonly bool IsSuccessful;

        public readonly TValue? Value;

        public readonly Exception? Fault;

        private DriverCallResult(bool isSuccessful, TValue? value, Exception? fault)
        {
            IsSuccessful = isSuccessful;
            Value = value;
            Fault = fault;
        }

        public static DriverCallResult<TValue> Succeeded(TValue value)
        {
            return new DriverCallResult<TValue>(true, value, null);
        }

        public static DriverCallResult<TValue> Faulted(Exception fault)
        {
            return new DriverCallResult<TValue>(false, default, fault);
        }
    }

    private readonly struct ReplayStepResult
    {
        public readonly bool IsDrifted;

        public readonly string? DriftReason;

        private ReplayStepResult(bool isDrifted, string? driftReason)
        {
            IsDrifted = isDrifted;
            DriftReason = driftReason;
        }

        public static ReplayStepResult Succeeded()
        {
            return new ReplayStepResult(false, null);
        }

        public static ReplayStepResult Drifted(string driftReason)
        {
            return new ReplayStepResult(true, driftReason);
        }
    }

    private readonly struct AdvanceStepResult
    {
        public readonly RunAdvancementStatus Status;

        public readonly string? TransientFailure;

        public readonly Exception? Fault;

        private AdvanceStepResult(RunAdvancementStatus status, string? transientFailure, Exception? fault)
        {
            Status = status;
            TransientFailure = transientFailure;
            Fault = fault;
        }

        public static AdvanceStepResult Progressible()
        {
            return new AdvanceStepResult(RunAdvancementStatus.Progressible, null, null);
        }

        public static AdvanceStepResult Waiting()
        {
            return new AdvanceStepResult(RunAdvancementStatus.Waiting, null, null);
        }

        public static AdvanceStepResult Completed()
        {
            return new AdvanceStepResult(RunAdvancementStatus.Completed, null, null);
        }

        public static AdvanceStepResult TransientlyFailed(string transientFailure)
        {
            return new AdvanceStepResult(RunAdvancementStatus.TransientlyFailed, transientFailure, null);
        }

        public static AdvanceStepResult Faulted(Exception fault)
        {
            return new AdvanceStepResult(RunAdvancementStatus.Faulted, null, fault);
        }
    }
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
    Completed
}

/// <summary>
/// Outcome classification of a <see cref="WorkflowRunExecutor.ReplaySegment"/> or <see cref="WorkflowRunExecutor.Replay"/> invocation.
/// </summary>
public enum RunReplayStatus
{
    Succeeded,
    Drifted,
    Faulted
}

/// <summary>
/// Represents the result of a <see cref="WorkflowRunExecutor.ReplaySegment"/> or <see cref="WorkflowRunExecutor.Replay"/> call.
/// </summary>
public readonly struct RunReplayResult
{
    public readonly RunReplayStatus Status;

    public readonly string? DriftReason;

    public readonly Exception? Fault;

    private RunReplayResult(RunReplayStatus status, string? driftReason, Exception? fault)
    {
        Status = status;
        DriftReason = driftReason;
        Fault = fault;
    }

    public static RunReplayResult Succeeded()
    {
        return new RunReplayResult(RunReplayStatus.Succeeded, null, null);
    }

    public static RunReplayResult Drifted(string driftReason)
    {
        ArgumentNullException.ThrowIfNull(driftReason);
        return new RunReplayResult(RunReplayStatus.Drifted, driftReason, null);
    }

    public static RunReplayResult Faulted(Exception fault)
    {
        ArgumentNullException.ThrowIfNull(fault);
        return new RunReplayResult(RunReplayStatus.Faulted, null, fault);
    }
}

/// <summary>
/// Outcome classification of a <see cref="WorkflowRunExecutor.Advance"/> invocation.
/// </summary>
public enum RunAdvancementStatus
{
    Progressible,
    Waiting,
    Completed,
    TransientlyFailed,
    Faulted
}

/// <summary>
/// Summarizes one bounded <see cref="WorkflowRunExecutor.Advance"/> call.
/// </summary>
public readonly struct RunAdvancementResult
{
    public readonly RunAdvancementStatus Status;

    public readonly int AdvancedCount;

    public readonly string? TransientFailure;

    public readonly Exception? Fault;

    private RunAdvancementResult(RunAdvancementStatus status, int advancedCount, string? transientFailure, Exception? fault)
    {
        Status = status;
        AdvancedCount = advancedCount;
        TransientFailure = transientFailure;
        Fault = fault;
    }

    public static RunAdvancementResult Progressible(int advancedCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(advancedCount);
        return new RunAdvancementResult(RunAdvancementStatus.Progressible, advancedCount, null, null);
    }

    public static RunAdvancementResult Waiting(int advancedCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(advancedCount);
        return new RunAdvancementResult(RunAdvancementStatus.Waiting, advancedCount, null, null);
    }

    public static RunAdvancementResult Completed(int advancedCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(advancedCount);
        return new RunAdvancementResult(RunAdvancementStatus.Completed, advancedCount, null, null);
    }

    public static RunAdvancementResult TransientlyFailed(int advancedCount, string transientFailure)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(advancedCount);
        ArgumentNullException.ThrowIfNull(transientFailure);
        return new RunAdvancementResult(RunAdvancementStatus.TransientlyFailed, advancedCount, transientFailure, null);
    }

    public static RunAdvancementResult Faulted(int advancedCount, Exception fault)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(advancedCount);
        ArgumentNullException.ThrowIfNull(fault);
        return new RunAdvancementResult(RunAdvancementStatus.Faulted, advancedCount, null, fault);
    }
}

/// <summary>
/// Outcome classification of a <see cref="WorkflowRunExecutor.HandleNotifications"/> invocation.
/// </summary>
public enum RunNotificationHandlingStatus
{
    Succeeded,
    Faulted
}

/// <summary>
/// Represents the result of a <see cref="WorkflowRunExecutor.HandleNotifications"/> call.
/// </summary>
public readonly struct RunNotificationHandlingResult
{
    public readonly RunNotificationHandlingStatus Status;

    public readonly Exception? Fault;

    private RunNotificationHandlingResult(RunNotificationHandlingStatus status, Exception? fault)
    {
        Status = status;
        Fault = fault;
    }

    public static RunNotificationHandlingResult Succeeded()
    {
        return new RunNotificationHandlingResult(RunNotificationHandlingStatus.Succeeded, null);
    }

    public static RunNotificationHandlingResult Faulted(Exception fault)
    {
        ArgumentNullException.ThrowIfNull(fault);
        return new RunNotificationHandlingResult(RunNotificationHandlingStatus.Faulted, fault);
    }
}
