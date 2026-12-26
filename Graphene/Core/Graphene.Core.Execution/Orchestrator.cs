using Graphene.Core.Execution.Abstractions;
using Graphene.Core.Execution.Exceptions;
using Graphene.Core.Execution.Messages;
using Crc32 = System.IO.Hashing.Crc32;

namespace Graphene.Core.Execution;

public sealed class WorkflowExecutionOrchestrator
{
    public readonly Guid InstanceId;
    public readonly Guid? ParentId;
    
    private readonly IValueSerializer _valueSerializer;
    
    /// <summary>
    /// The execution environment providing side effect related services.
    /// </summary>
    private readonly IExecutionEnvironment _environment;

    /// <summary>
    /// The execution context is active or not.
    /// </summary>
    public bool IsActive { get; private set; }
    private readonly CancellationTokenSource _shutdownTokenSource;
    private readonly SemaphoreSlim _semaphore;
    
    /// <summary>
    /// The execution context is valid or not.
    /// </summary>
    public bool IsValid { get; private set; }
    
    /// <summary>
    /// The execution context is ready for advancement or signal handling or not.
    /// </summary>
    public bool IsReady { get; private set; }

    /// <summary>
    /// Workflow driver controlled by the execution context.
    /// </summary>
    private readonly IWorkflowDriver _driver;

    /// <summary>
    /// The execution context is waiting for some condition or not.
    /// </summary>
    public bool IsWaiting { get; private set; }
    

    /// <summary>
    /// The execution context is terminated or not.
    /// </summary>
    public bool IsTerminated { get; private set; }

    /// <summary>
    /// The execution context is successfully terminated or not, only meaningful when it is terminated.
    /// </summary>
    public bool IsSuccessfullyTerminated { get; private set; }
    public byte[]? Result { get; private set; }
    public string? Failure { get; private set; }
    
    /// <summary>
    /// The inbox cursor of the execution
    /// </summary>
    public int InboxCursor { get; private set; }
    
    /// <summary>
    /// The main orchestration advancement progression.
    /// </summary>
    private int _progression;
    
    /// <summary>
    /// The outcome for the previously executed command.
    /// </summary>
    private byte[] _previousOutcome;
    
    /// <summary>
    /// The current active command.
    /// </summary>
    private IDriverCommand? _currentCommand;
    
    /// <summary>
    /// Current pending execution events.
    /// </summary>
    private readonly List<IExecutionEvent> _pendingExecutionEvents;
    public IReadOnlyList<IExecutionEvent> PendingExecutionEvents => _pendingExecutionEvents;

    public WorkflowExecutionOrchestrator(
        Guid instanceId,
        Guid? parentId,
        IValueSerializer valueSerializer,
        IWorkflowDriver driver,
        IExecutionEnvironment environment)
    {
        InstanceId = instanceId;
        ParentId = parentId;
        
        _valueSerializer = valueSerializer;
        _environment = environment;

        IsActive = true;
        _shutdownTokenSource = new CancellationTokenSource();
        _semaphore =  new SemaphoreSlim(1, 1);
        
        IsValid = true;

        IsReady = false;
        
        _driver = driver;
        
        IsWaiting = false;
        
        IsTerminated = false;
        
        IsSuccessfullyTerminated = false;
        Result = null;
        Failure = null;

        InboxCursor = 0;

        _progression = 0;
        _previousOutcome = null!;
        _currentCommand = null;

        _pendingExecutionEvents = [];
    }

    #region Replay

    public async Task ReplaySegment(IEnumerable<IExecutionEvent> executionEvents)
    {
        if (!IsActive)
        {
            throw new ExecutionShutdownException();
        }
        
        if (!IsValid)
        {
            throw new InvalidOperationException("The execution is not valid.");
        }
        
        if (IsReady)
        {
            throw new InvalidOperationException("The execution has already been replayed.");
        }
        
        foreach (var executionEvent in executionEvents)
        {
            await SerializeDriverAccess(async () =>
            {
                if (IsTerminated)
                {
                    IsValid = false;
                    throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
                }

                switch (executionEvent)
                {
                    case ActionInvokedExecutionEvent actionInvoked:
                        await ReplayActionInvoked(actionInvoked);
                        break;
                    
                    case WaitExecutedExecutionEvent waitExecuted:
                        await ReplayWaitExecuted(waitExecuted);
                        break;
                    
                    case SignalHandledExecutionEvent signalHandled:
                        await ReplaySignalHandled(signalHandled);
                        break;
                    
                    case WaitTimeoutHandledExecutionEvent waitTimeoutHandled:
                        ReplayWaitTimeoutHandled(waitTimeoutHandled);
                        break;
                    
                    case ExecutionCompletedExecutionEvent _:
                        await ReplayExecutionCompleted();
                        break;
                    
                    case ExecutionFailedExecutionEvent executionFailedUnexpectedly:
                        await ReplayExecutionFailed(executionFailedUnexpectedly);
                        break;
                    
                    default:
                        IsValid = false;
                        throw new InvalidOperationException();
                }
            });
        }
    }

    public void CompleteReplay()
    {
        if (!IsActive)
        {
            throw new ExecutionShutdownException();
        }
        
        if (!IsValid)
        {
            throw new InvalidOperationException("The execution is not valid.");
        }
        
        if (IsReady)
        {
            throw new InvalidOperationException("The execution has already been replayed.");
        }

        IsReady = true;
    }

    public async Task Replay(IEnumerable<IExecutionEvent> executionEvents)
    {
        await ReplaySegment(executionEvents);
        CompleteReplay();
    }

    private async Task ReplayActionInvoked(ActionInvokedExecutionEvent actionInvoked)
    {
        if (IsWaiting)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
        }

        var advancement = await _driver.Advance(_previousOutcome);

        if (advancement.Status != WorkflowDriverAdvancement.AdvancementStatus.Progressed)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
        }

        _currentCommand = advancement.Command;

        if (_currentCommand is not InvokeActionDriverCommand invokeAction)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The command was not invoke action.");
        }
        
        if (invokeAction.ActionName != actionInvoked.ActionName)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "Action's name mismatches.");
        }

        if (Crc32.HashToUInt32(invokeAction.Payload) != actionInvoked.Checksum)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The checksum mismatch.");
        }
        
        CompleteCurrentCommand(actionInvoked.Outcome);
    }

    private async Task ReplayWaitExecuted(WaitExecutedExecutionEvent waitExecuted)
    {
        if (IsWaiting)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
        }
        
        var advancement = await _driver.Advance(_previousOutcome);

        if (advancement.Status != WorkflowDriverAdvancement.AdvancementStatus.Progressed)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
        }
        
        _currentCommand = advancement.Command;
        
        if (_currentCommand is not WaitDriverCommand wait)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The command was not wait.");
        }

        wait.TimeoutInSeconds = Coerce(wait.TimeoutInSeconds);
        waitExecuted.TimeoutInSeconds = Coerce(waitExecuted.TimeoutInSeconds);

        if (wait.TimeoutInSeconds != null && waitExecuted.TimeoutInSeconds == null || wait.TimeoutInSeconds == null && waitExecuted.TimeoutInSeconds != null)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The wait timeouts mismatch.");
        }

        if (wait.TimeoutInSeconds != null && waitExecuted.TimeoutInSeconds != null)
        {
            if (Math.Abs(wait.TimeoutInSeconds.Value - waitExecuted.TimeoutInSeconds.Value) >= 1e-6)
            {
                IsValid = false;
                throw new ExecutionDriftException(InstanceId, _progression, "The wait timeouts mismatch.");
            }
        }

        var waitCondition = await _driver.EvaluateWaitCondition();

        if (waitExecuted.DidWait && !waitCondition)
        {
            IsWaiting = true;
        }
        else if (!waitExecuted.DidWait && waitCondition)
        {
            CompleteCurrentCommand(_valueSerializer.Serialize(true));
        }
        else
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "Wait conditions mismatch.");
        }
    }

    private async Task ReplaySignalHandled(SignalHandledExecutionEvent signalHandled)
    {   
        await _driver.InvokeSignalHandler(signalHandled.Channel, signalHandled.Payload);

        if (IsWaiting && await _driver.EvaluateWaitCondition())
        {
            CompleteCurrentCommand(_valueSerializer.Serialize(true));
            
            IsWaiting = false;
        }

        ++InboxCursor;
    }

    private void ReplayWaitTimeoutHandled(WaitTimeoutHandledExecutionEvent waitTimeoutHandled)
    {
        if (IsWaiting && waitTimeoutHandled.Progression == _progression)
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
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
        }
        
        var advancement = await _driver.Advance(_previousOutcome);

        if (advancement.Status != WorkflowDriverAdvancement.AdvancementStatus.Completed)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was not completed.");
        }

        IsTerminated = true;
        IsSuccessfullyTerminated = true;
        Result = await _driver.RetrieveResult();
    }

    private async Task ReplayExecutionFailed(ExecutionFailedExecutionEvent executionFailed)
    {
        if (IsWaiting)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
        }
        
        var advancement = await _driver.Advance(_previousOutcome);

        if (advancement.Status != WorkflowDriverAdvancement.AdvancementStatus.Failed)
        {
            IsValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was not failed unexpectedly.");
        }
        
        IsTerminated = true;
        IsSuccessfullyTerminated = false;
        Failure = executionFailed.FailureMessage;
    }
    
    #endregion

    #region Advance

    public async Task<ExecutionAdvancement> Advance(int maximumNumberOfAdvancements)
    {
        if (maximumNumberOfAdvancements <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maximumNumberOfAdvancements), "The maximumNumberOfAdvancements must be greater than zero.");
        }
        
        if (!IsActive)
        {
            throw new ExecutionShutdownException();
        }
        
        if (!IsValid)
        {
            throw new InvalidOperationException("The execution is not valid.");
        }
        
        if (!IsReady)
        {
            throw new InvalidOperationException("The execution is not ready.");
        }

        if (IsTerminated)
        {
            return IsSuccessfullyTerminated ? ExecutionAdvancement.Completed(0) : ExecutionAdvancement.Failed(0);
        }
        
        var numberOfSuccessAdvancements = 0;
        var baseline = _pendingExecutionEvents.Count;

        while (numberOfSuccessAdvancements < maximumNumberOfAdvancements)
        {
            var (status, transientFailure) = await AdvanceOne();

            numberOfSuccessAdvancements = _pendingExecutionEvents.Count - baseline;

            switch (status)
            {
                case ExecutionAdvancementStatus.Progressible:
                    break;
                
                case ExecutionAdvancementStatus.Waiting:
                    return ExecutionAdvancement.Waiting(numberOfSuccessAdvancements);
                
                case ExecutionAdvancementStatus.Completed:
                    return ExecutionAdvancement.Completed(numberOfSuccessAdvancements);
                
                case ExecutionAdvancementStatus.Failed:
                    return ExecutionAdvancement.Failed(numberOfSuccessAdvancements);
                
                case ExecutionAdvancementStatus.TransientlyFailed:
                    return ExecutionAdvancement.TransientlyFailed(numberOfSuccessAdvancements, transientFailure!);
            }
        }
        
        return ExecutionAdvancement.Progressible(numberOfSuccessAdvancements);
    }

    private async Task<(ExecutionAdvancementStatus Status, string? TransientFailure)> AdvanceOne()
    {
        if (IsWaiting)
        {
            return (ExecutionAdvancementStatus.Waiting, null);
        }

        if (_currentCommand == null)
        {
            var advancement = await SerializeDriverAccess(() => _driver.Advance(_previousOutcome));

            switch (advancement.Status)
            {
                case WorkflowDriverAdvancement.AdvancementStatus.Progressed:
                    _currentCommand = advancement.Command;
                    break;
                
                case WorkflowDriverAdvancement.AdvancementStatus.Completed:
                    IsTerminated = true;
                    IsSuccessfullyTerminated = true;
                    Result = await SerializeDriverAccess(() => _driver.RetrieveResult());
                
                    _pendingExecutionEvents.Add(new ExecutionCompletedExecutionEvent());
                    
                    return (ExecutionAdvancementStatus.Completed, null);
                
                case WorkflowDriverAdvancement.AdvancementStatus.Failed:
                    var failureMessage = advancement.Failure.Message;
                    
                    IsTerminated = true;
                    IsSuccessfullyTerminated = false;
                    Failure = failureMessage;
                    
                    _pendingExecutionEvents.Add(new ExecutionFailedExecutionEvent
                    {
                        FailureMessage = Failure
                    });
                    
                    return (ExecutionAdvancementStatus.Failed, null);
                
                default:
                    IsValid = false;
                    throw new InvalidOperationException();
            }
        }
        
        switch (_currentCommand)
        {
            case InvokeActionDriverCommand invokeAction:
                var actionName = invokeAction.ActionName;
                var payload = invokeAction.Payload;
                
                ActionInvocationResult actionInvocationResult;

                try
                {
                    actionInvocationResult = await _environment.InvokeAction(actionName, payload, _shutdownTokenSource.Token);
                }
                catch (OperationCanceledException operationCanceledException) when (operationCanceledException.CancellationToken == _shutdownTokenSource.Token)
                {
                    throw new ExecutionShutdownException();
                }

                if (!actionInvocationResult.IsSuccessful)
                {
                    return (ExecutionAdvancementStatus.TransientlyFailed, actionInvocationResult.FailureMessage);
                }
                
                CompleteCurrentCommand(actionInvocationResult.Outcome);
                    
                _pendingExecutionEvents.Add(new ActionInvokedExecutionEvent
                {
                    ActionName = actionName,
                    Outcome = actionInvocationResult.Outcome,
                    Checksum = Crc32.HashToUInt32(invokeAction.Payload)
                });
                
                break;
            
            case WaitDriverCommand wait:
                wait.TimeoutInSeconds = Coerce(wait.TimeoutInSeconds);

                if (!await SerializeDriverAccess(() => _driver.EvaluateWaitCondition()))
                {
                    if (wait.TimeoutInSeconds.HasValue)
                    {
                        WaitTimeoutRegistrationResult waitTimeoutRegistrationResult;
                        
                        try
                        {
                            waitTimeoutRegistrationResult = await _environment.RegisterWaitTimeout(InstanceId, _progression, wait.TimeoutInSeconds.Value, _shutdownTokenSource.Token);
                        }
                        catch (OperationCanceledException operationCanceledException) when (operationCanceledException.CancellationToken == _shutdownTokenSource.Token)
                        {
                            throw new ExecutionShutdownException();
                        }

                        if (!waitTimeoutRegistrationResult.IsSuccessful)
                        {
                            return (ExecutionAdvancementStatus.TransientlyFailed, waitTimeoutRegistrationResult.FailureMessage);
                        }
                    }
                    
                    IsWaiting = true;
                }
                else
                {
                    CompleteCurrentCommand(_valueSerializer.Serialize(true));
                }
                
                _pendingExecutionEvents.Add(new WaitExecutedExecutionEvent
                {
                    DidWait = IsWaiting,
                    TimeoutInSeconds = wait.TimeoutInSeconds
                });

                if (IsWaiting)
                {
                    return (ExecutionAdvancementStatus.Waiting, null);
                }
                
                break;
            
            default:
                IsValid = false;
                throw new InvalidOperationException(); 
        }

        return (ExecutionAdvancementStatus.Progressible, null);
    }

    #endregion

    #region Notification

    public async Task<bool> HandleNotifications(IEnumerable<INotification> notifications)
    {
        if (!IsActive)
        {
            throw new ExecutionShutdownException();
        }
        
        if (!IsValid)
        {
            throw new InvalidOperationException("The execution is not valid.");
        }
        
        if (!IsReady)
        {
            throw new InvalidOperationException("The execution is not ready.");
        }
        
        if (IsTerminated)
        {
            throw new InvalidOperationException("The execution is terminated.");
        }

        foreach (var notification in notifications)
        {
            try
            {
                await _semaphore.WaitAsync();

                if (!IsActive)
                {
                    throw new ExecutionShutdownException();
                }

                await HandleNotification(notification);
            }
            finally
            {
                _semaphore.Release();
            }
        }

        return true;
    }
    
    private async Task HandleNotification(INotification notification)
    {
        switch (notification)
        {
            case SignalNotification signal:
                await _driver.InvokeSignalHandler(signal.Channel, signal.Payload);
                    
                if (IsWaiting && await _driver.EvaluateWaitCondition())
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
                if (IsWaiting && _progression == waitTimeout.Progression)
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
                IsValid = false;
                throw new InvalidOperationException();
        }

        ++InboxCursor;
    }

    #endregion
    
    private void CompleteCurrentCommand(byte[] outcome)
    {
        _previousOutcome = outcome;
        _currentCommand = null;
        ++_progression;
    }

    private async Task SerializeDriverAccess(Func<Task> transaction)
    {
        try
        {
            await _semaphore.WaitAsync();

            if (!IsActive)
            {
                throw new ExecutionShutdownException();
            }

            await transaction();
        }
        finally
        {
            _semaphore.Release();
        }
    }

    private async Task<TValue> SerializeDriverAccess<TValue>(Func<Task<TValue>> transaction)
    {
        try
        {
            await _semaphore.WaitAsync();

            if (!IsActive)
            {
                throw new ExecutionShutdownException();
            }

            return await transaction();
        }
        finally
        {
            _semaphore.Release();
        }
    }

    private static double? Coerce(double? value)
    {
        if (value.HasValue && (double.IsNaN(value.Value) || double.IsInfinity(value.Value)))
        {
            value = null;
        }

        return value;
    }

    #region Utilities

    public async Task Shutdown()
    {
        try
        {
            await _semaphore.WaitAsync();

            if (!IsActive)
            {
                return;
            }

            IsActive = false;
        }
        finally
        {
            _semaphore.Release();
        }

        await _shutdownTokenSource.CancelAsync();
        await _driver.Shutdown();
    }

    public void ClearPendingExecutionEvents()
    {
        _pendingExecutionEvents.Clear();
    }

    #endregion
}

public readonly struct ExecutionAdvancement
{
    public readonly ExecutionAdvancementStatus Status;

    public readonly int NumberOfSuccessAdvancements;
    
    public readonly string TransientFailure;

    private ExecutionAdvancement(ExecutionAdvancementStatus status, int numberOfSuccessAdvancements, string transientFailure)
    {
        Status = status;
        NumberOfSuccessAdvancements = numberOfSuccessAdvancements;
        TransientFailure = transientFailure;
    }

    public static ExecutionAdvancement Progressible(int numberOfSuccessAdvancements)
    {
        return new ExecutionAdvancement(ExecutionAdvancementStatus.Progressible, numberOfSuccessAdvancements, null!);
    }
    
    public static ExecutionAdvancement Waiting(int numberOfSuccessAdvancements)
    {
        return new ExecutionAdvancement(ExecutionAdvancementStatus.Waiting, numberOfSuccessAdvancements, null!);
    }

    public static ExecutionAdvancement Completed(int numberOfSuccessAdvancements)
    {
        return new ExecutionAdvancement(ExecutionAdvancementStatus.Completed, numberOfSuccessAdvancements, null!);
    }
    
    public static ExecutionAdvancement Failed(int numberOfSuccessAdvancements)
    {
        return new ExecutionAdvancement(ExecutionAdvancementStatus.Failed, numberOfSuccessAdvancements, null!);
    }
    
    public static ExecutionAdvancement TransientlyFailed(int numberOfSuccessAdvancements, string transientFailure)
    {
        return new ExecutionAdvancement(ExecutionAdvancementStatus.TransientlyFailed, numberOfSuccessAdvancements, transientFailure);
    }
}

public enum ExecutionAdvancementStatus
{
    Progressible,
    Waiting,
    Completed,
    Failed,
    TransientlyFailed
}