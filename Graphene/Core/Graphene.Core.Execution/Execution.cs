using Graphene.Core.Execution.Abstractions;
using Graphene.Core.Execution.Exceptions;
using Graphene.Core.Execution.Messages;
using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution;

public sealed class WorkflowExecutionContext
{
    public readonly Guid InstanceId;
    public readonly Guid? ParentId;

    private readonly IWorkflowDriver _driver;
    private readonly IExecutionEnvironment _environment;

    private volatile bool _isValid;
    private bool _isReady;
    
    public bool IsWaiting { get; private set; }
    
    public bool IsTerminated { get; private set; }
    
    public bool IsCompleted { get; private set; }
    public IWireValue Result { get; private set; }
    
    public bool IsFailed { get; private set; }
    public IWireValue Failure { get; private set; }
    
    private int _progression;
    private IWireValue _currentOutcome;
    private bool _isCurrentCommandFailed;
    private IDriverCommand? _currentCommand;
    
    private readonly List<IExecutionEvent> _pendingExecutionEvents;
    public IReadOnlyList<IExecutionEvent> PendingExecutionEvents => _pendingExecutionEvents;

    public WorkflowExecutionContext(
        Guid instanceId,
        Guid? parentId,
        IWorkflowDriver driver,
        IExecutionEnvironment environment)
    {
        InstanceId = instanceId;
        ParentId = parentId;
        
        _driver = driver;
        _environment = environment;

        _isValid = true;
        _isReady = false;
        
        IsWaiting = false;
        
        IsTerminated = false;
        
        IsCompleted = false;
        Result = NullWireValue.Instance;;
            
        IsFailed = false;
        Failure = NullWireValue.Instance;

        _progression = 0;
        _currentOutcome = NullWireValue.Instance;
        _isCurrentCommandFailed = false;
        _currentCommand = null;

        _pendingExecutionEvents = [];
    }

    #region Replay

    public async Task Replay(IEnumerable<IExecutionEvent> executionEvents)
    {
        if (!_isValid)
        {
            throw new InvalidOperationException("The execution is not valid.");
        }
        
        if (_isReady)
        {
            throw new InvalidOperationException("The execution was already replayed.");
        }

        foreach (var executionEvent in executionEvents)
        {
            if (!_isValid)
            {
                throw new InvalidOperationException("The execution is not valid.");
            }
            
            if (IsTerminated)
            {
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
            }
            
            switch (executionEvent)
            {
                case ActionInvokedExecutionEvent actionInvoked:
                    await ReplayActionInvoked(actionInvoked);
                    break;
                
                case WaitingBeganExecutionEvent:
                    await ReplayWaitBegan();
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
                
                case ExecutionFailedUnexpectedlyExecutionEvent executionFailedUnexpectedly:
                    await ReplayExecutionFailedUnexpectedly(executionFailedUnexpectedly);
                    break;
                
                case ExecutionFailedByActionInvocationExecutionEvent executionFailedByActionInvocation:
                    await ReplayExecutionFailedByActionInvocation(executionFailedByActionInvocation);
                    break;
                
                default:
                    throw new InvalidOperationException();
            }
        }

        _isReady = true;
    }

    private async Task ReplayActionInvoked(ActionInvokedExecutionEvent actionInvoked)
    {
        if (IsWaiting)
        {
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
        }

        var advancement = await _driver.Advance(_currentOutcome, _isCurrentCommandFailed);

        if (advancement.Type != WorkflowDriverAdvancement.AdvancementType.Progressed)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
        }

        _currentCommand = advancement.Command;

        if (_currentCommand is not InvokeActionDriverCommand invokeAction)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The command was not invoke action.");
        }
        
        if (invokeAction.ActionName != actionInvoked.ActionName)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "Action's name mismatches.");
        }

        if (!invokeAction.ShouldPropagateFailure && actionInvoked.IsFailed)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution should have failed.");
        }
        
        CompleteCurrentCommand(actionInvoked.Outcome, actionInvoked.IsFailed);
    }

    private async Task ReplayWaitBegan()
    {
        if (IsWaiting)
        {
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
        }
        
        var advancement = await _driver.Advance(_currentOutcome, _isCurrentCommandFailed);

        if (advancement.Type != WorkflowDriverAdvancement.AdvancementType.Progressed)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
        }
        
        _currentCommand = advancement.Command;
        
        if (_currentCommand is not WaitDriverCommand)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The command was not wait.");
        }

        if (!await _driver.EvaluateWaitCondition())
        {
            IsWaiting = true;
        }
        else
        {
            CompleteCurrentCommand(BooleanWireValue.True, false);
        }
    }

    private async Task ReplaySignalHandled(SignalHandledExecutionEvent signalHandled)
    {   
        await _driver.InvokeSignalHandler(signalHandled.Channel, signalHandled.Payload);

        if (IsWaiting && await _driver.EvaluateWaitCondition())
        {
            CompleteCurrentCommand(BooleanWireValue.True, false);
            
            IsWaiting = false;
        }
    }

    private void ReplayWaitTimeoutHandled(WaitTimeoutHandledExecutionEvent waitTimeoutHandled)
    {
        if (IsWaiting && waitTimeoutHandled.Progression == _progression)
        {
            CompleteCurrentCommand(BooleanWireValue.False, false);
            
            IsWaiting = false;
        }
    }

    private async Task ReplayExecutionCompleted()
    {
        if (IsWaiting)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
        }
        
        var advancement = await _driver.Advance(_currentOutcome, _isCurrentCommandFailed);

        if (advancement.Type != WorkflowDriverAdvancement.AdvancementType.Completed)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was not completed.");
        }

        IsTerminated = true;
        
        IsCompleted = true;
        Result = await _driver.GetResult();
    }

    private async Task ReplayExecutionFailedUnexpectedly(ExecutionFailedUnexpectedlyExecutionEvent executionFailedUnexpectedly)
    {
        if (IsWaiting)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
        }
        
        var advancement = await _driver.Advance(_currentOutcome, _isCurrentCommandFailed);

        if (advancement.Type != WorkflowDriverAdvancement.AdvancementType.Failed)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was not failed unexpectedly.");
        }
        
        IsTerminated = true;
        IsFailed = true;
        Failure = new StringWireValue(executionFailedUnexpectedly.FailureMessage);
    }
    
    private async Task ReplayExecutionFailedByActionInvocation(ExecutionFailedByActionInvocationExecutionEvent executionFailedByActionInvocation)
    {
        if (IsWaiting)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
        }
        
        var advancement = await _driver.Advance(_currentOutcome, _isCurrentCommandFailed);

        if (advancement.Type != WorkflowDriverAdvancement.AdvancementType.Progressed)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
        }

        _currentCommand = advancement.Command;
        
        if (_currentCommand is not InvokeActionDriverCommand invokeAction)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The command was not invoke action.");
        }
        
        if (invokeAction.ActionName != executionFailedByActionInvocation.ActionName)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The action's name mismatches.");
        }

        if (invokeAction.ShouldPropagateFailure)
        {
            _isValid = false;
            throw new ExecutionDriftException(InstanceId, _progression, "The execution should have not failed.");
        }

        IsTerminated = true;
        IsFailed = true;
        Failure = executionFailedByActionInvocation.Failure;
    }
    
    #endregion

    #region Advance

    public async Task<ExecutionAdvancement> Advance()
    {
        if (!_isValid)
        {
            throw new InvalidOperationException("The execution is not valid.");
        }
        
        if (!_isReady)
        {
            throw new InvalidOperationException("The execution is not ready.");
        }

        if (IsTerminated)
        {
            return IsCompleted ? ExecutionAdvancement.Completed : ExecutionAdvancement.Failed;
        }

        if (IsWaiting)
        {
            return ExecutionAdvancement.Waiting;
        }

        if (_currentCommand == null)
        {
            var advancement = await _driver.Advance(_currentOutcome, _isCurrentCommandFailed);

            switch (advancement.Type)
            {
                case WorkflowDriverAdvancement.AdvancementType.Progressed:
                    _currentCommand = advancement.Command;
                    break;
                
                case WorkflowDriverAdvancement.AdvancementType.Completed:
                    IsTerminated = true;
                    
                    IsCompleted = true;
                    Result = await _driver.GetResult();
                
                    _pendingExecutionEvents.Add(new ExecutionCompletedExecutionEvent());
                    
                    return ExecutionAdvancement.Completed;
                
                case WorkflowDriverAdvancement.AdvancementType.Failed:
                    var failureMessage = advancement.Failure.Message;
                    
                    IsTerminated = true;
                    
                    IsFailed = true;
                    Failure = new StringWireValue(failureMessage);
                    
                    _pendingExecutionEvents.Add(new ExecutionFailedUnexpectedlyExecutionEvent
                    {
                        FailureMessage = failureMessage
                    });
                    
                    return ExecutionAdvancement.Failed;
                
                default:
                    throw new InvalidOperationException();
            }
        }

        return await TryHandleCurrentCommandAsync();
    }

    private async Task<ExecutionAdvancement> TryHandleCurrentCommandAsync()
    {
        switch (_currentCommand)
        {
            case InvokeActionDriverCommand invokeAction:
                var actionName = invokeAction.ActionName;
                var payload = invokeAction.Payload;
                
                var result = await _environment.InvokeAction(actionName, payload);
                var outcomeOrFailure = result.Collapse(outcome => outcome, failure => failure);

                if (!result.IsLeft && !invokeAction.ShouldPropagateFailure)
                {
                    IsTerminated = true;
                    IsFailed = true;
                    Failure = outcomeOrFailure;
                    
                    _pendingExecutionEvents.Add(new ExecutionFailedByActionInvocationExecutionEvent
                    {
                        ActionName = actionName,
                        Failure = outcomeOrFailure
                    });

                    return ExecutionAdvancement.Failed;
                }
                
                CompleteCurrentCommand(outcomeOrFailure, !result.IsLeft);
                    
                _pendingExecutionEvents.Add(new ActionInvokedExecutionEvent
                {
                    ActionName = actionName,
                    Outcome = outcomeOrFailure,
                    IsFailed = !result.IsLeft
                });
                
                break;
            
            case WaitDriverCommand wait:
                if (!await _driver.EvaluateWaitCondition())
                {
                    if (wait.TimeoutInSeconds.HasValue)
                    {
                        try
                        {
                            await _environment.RegisterWaitTimeout(InstanceId, _progression, wait.TimeoutInSeconds.Value);
                        }
                        catch
                        {
                            return ExecutionAdvancement.Progressible;
                        }
                    }
                    
                    IsWaiting = true;
                }
                else
                {
                    CompleteCurrentCommand(BooleanWireValue.True, false);
                }
                
                _pendingExecutionEvents.Add(new WaitingBeganExecutionEvent());
                
                break;
            
            default:
                _isValid = false;
                throw new InvalidOperationException(); 
        }

        return ExecutionAdvancement.Progressible;
    }

    #endregion

    #region Notification

    public async Task HandleNotifications(IEnumerable<INotification> notifications)
    {
        if (!_isValid)
        {
            throw new InvalidOperationException("The execution is not valid.");
        }
        
        if (!_isReady)
        {
            throw new InvalidOperationException("The execution is not ready.");
        }

        foreach (var notification in notifications)
        {
            switch (notification)
            {
                case SignalNotification signal:
                    await _driver.InvokeSignalHandler(signal.Channel, signal.Payload);
                    
                    if (IsWaiting && await _driver.EvaluateWaitCondition())
                    {
                        CompleteCurrentCommand(BooleanWireValue.True, false);
                        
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
                        CompleteCurrentCommand(BooleanWireValue.False, false);
                        
                        IsWaiting = false;
                    }
                    
                    _pendingExecutionEvents.Add(new WaitTimeoutHandledExecutionEvent
                    {
                        Progression = waitTimeout.Progression
                    });
                    
                    break;
                
                default:
                    _isValid = false;
                    throw new InvalidOperationException();
            }
        }
    }

    #endregion

    #region Utilities

    public void ClearPendingExecutionEvents()
    {
        _pendingExecutionEvents.Clear();
    }

    private void CompleteCurrentCommand(IWireValue outcome, bool isFailed)
    {
        _currentOutcome = outcome;
        _isCurrentCommandFailed = isFailed;
        _currentCommand = null;
        ++_progression;
    }

    #endregion
}

public enum ExecutionAdvancement
{
    Progressible,
    Waiting,
    Completed,
    Failed,
    ShutDown 
}