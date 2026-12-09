using Graphene.Core.Execution.Abstractions;
using Graphene.Core.Execution.Exceptions;
using Graphene.Core.Execution.Messages;
using Graphene.Core.Execution.Primitives;

namespace Graphene.Core.Execution;

public sealed class GrapheneWorkflowExecutionContext
    {
        public readonly Guid InstanceId;
        public readonly Guid? ParentId;

        private readonly IGrapheneWorkflowDriver _workflowDriver;
        private readonly IGrapheneExecutionEnvironment _executionEnvironment;

        private bool _isValid;
        private bool _isActive;
        
        public bool IsWaiting { get; private set; }
        
        public bool IsTerminated { get; private set; }
        
        public bool IsCompleted { get; private set; }
        public IWireValue Result { get; private set; }
        
        public bool IsFailed { get; private set; }
        public IWireValue Failure { get; private set; }
        
        private int _progression;
        private IWireValue _currentOutcome;
        private bool _isCurrentCommandFailed;
        private IGrapheneDriverCommand? _currentCommand;
        
        private readonly List<IGrapheneExecutionEvent> _pendingExecutionEvents;
        public IReadOnlyList<IGrapheneExecutionEvent> PendingExecutionEvents => _pendingExecutionEvents;

        public GrapheneWorkflowExecutionContext(
            Guid instanceId,
            Guid? parentId,
            IGrapheneWorkflowDriver workflowDriver,
            IGrapheneExecutionEnvironment executionEnvironment)
        {
            InstanceId = instanceId;
            ParentId = parentId;
            
            _workflowDriver = workflowDriver;
            _executionEnvironment = executionEnvironment;

            _isValid = true;
            _isActive = false;
            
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

        public async Task ReplayAsync(IEnumerable<IGrapheneExecutionEvent> executionEvents)
        {
            if (!_isValid)
            {
                throw new InvalidOperationException();
            }
            
            if (_isActive)
            {
                throw new InvalidOperationException();
            }

            foreach (var executionEvent in executionEvents)
            {
                if (IsTerminated)
                {
                    throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
                }
                
                switch (executionEvent)
                {
                    case GrapheneActionInvokedExecutionEvent actionInvoked:
                        await ReplayActionInvokedAsync(actionInvoked);
                        break;
                    
                    case GrapheneWaitingBeganExecutionEvent:
                        await ReplayWaitBeganAsync();
                        break;
                    
                    case GrapheneSignalHandledExecutionEvent signalHandled:
                        await ReplaySignalHandledAsync(signalHandled);
                        break;
                    
                    case GrapheneWaitTimeoutHandledExecutionEvent waitTimeoutHandled:
                        ReplayWaitTimeoutHandled(waitTimeoutHandled);
                        break;
                    
                    case GrapheneExecutionCompletedExecutionEvent _:
                        await ReplayExecutionCompletedAsync();
                        break;
                    
                    case GrapheneExecutionFailedUnexpectedlyExecutionEvent executionFailedUnexpectedly:
                        await ReplayExecutionFailedUnexpectedlyAsync(executionFailedUnexpectedly);
                        break;
                    
                    case GrapheneExecutionFailedByActionInvocationExecutionEvent executionFailedByActionInvocation:
                        await ReplayExecutionFailedByActionInvocationAsync(executionFailedByActionInvocation);
                        break;
                    
                    default:
                        throw new InvalidOperationException();
                }
            }

            _isActive = true;
        }

        private async Task ReplayActionInvokedAsync(GrapheneActionInvokedExecutionEvent actionInvoked)
        {
            if (IsWaiting)
            {
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
            }

            var advancement = await _workflowDriver.AdvanceAsync(_currentOutcome, _isCurrentCommandFailed);

            if (advancement.Type != GrapheneWorkflowDriverAdvancement.AdvancementType.Progressed)
            {
                _isValid = false;
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
            }

            _currentCommand = advancement.Command;

            if (_currentCommand is not GrapheneInvokeActionDriverCommand invokeAction)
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

        private async Task ReplayWaitBeganAsync()
        {
            if (IsWaiting)
            {
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
            }
            
            var advancement = await _workflowDriver.AdvanceAsync(_currentOutcome, _isCurrentCommandFailed);

            if (advancement.Type != GrapheneWorkflowDriverAdvancement.AdvancementType.Progressed)
            {
                _isValid = false;
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
            }
            
            _currentCommand = advancement.Command;
            
            if (_currentCommand is not GrapheneWaitDriverCommand)
            {
                _isValid = false;
                throw new ExecutionDriftException(InstanceId, _progression, "The command was not wait.");
            }

            if (!await _workflowDriver.EvaluateWaitConditionAsync())
            {
                IsWaiting = true;
            }
            else
            {
                CompleteCurrentCommand(BooleanWireValue.True, false);
            }
        }

        private async Task ReplaySignalHandledAsync(GrapheneSignalHandledExecutionEvent signalHandled)
        {   
            await _workflowDriver.InvokeSignalHandlerAsync(signalHandled.Channel, signalHandled.Payload);

            if (IsWaiting && await _workflowDriver.EvaluateWaitConditionAsync())
            {
                CompleteCurrentCommand(BooleanWireValue.True, false);
                
                IsWaiting = false;
            }
        }

        private void ReplayWaitTimeoutHandled(GrapheneWaitTimeoutHandledExecutionEvent waitTimeoutHandled)
        {
            if (IsWaiting && waitTimeoutHandled.Progression == _progression)
            {
                CompleteCurrentCommand(BooleanWireValue.False, false);
                
                IsWaiting = false;
            }
        }

        private async Task ReplayExecutionCompletedAsync()
        {
            if (IsWaiting)
            {
                _isValid = false;
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
            }
            
            var advancement = await _workflowDriver.AdvanceAsync(_currentOutcome, _isCurrentCommandFailed);

            if (advancement.Type != GrapheneWorkflowDriverAdvancement.AdvancementType.Completed)
            {
                _isValid = false;
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was not completed.");
            }

            IsTerminated = true;
            
            IsCompleted = true;
            Result = await _workflowDriver.GetResultAsync();
        }

        private async Task ReplayExecutionFailedUnexpectedlyAsync(GrapheneExecutionFailedUnexpectedlyExecutionEvent executionFailedUnexpectedly)
        {
            if (IsWaiting)
            {
                _isValid = false;
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
            }
            
            var advancement = await _workflowDriver.AdvanceAsync(_currentOutcome, _isCurrentCommandFailed);

            if (advancement.Type != GrapheneWorkflowDriverAdvancement.AdvancementType.Failed)
            {
                _isValid = false;
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was not failed unexpectedly.");
            }
            
            IsTerminated = true;
            IsFailed = true;
            Failure = new StringWireValue(executionFailedUnexpectedly.FailureMessage);
        }
        
        private async Task ReplayExecutionFailedByActionInvocationAsync(GrapheneExecutionFailedByActionInvocationExecutionEvent executionFailedByActionInvocation)
        {
            if (IsWaiting)
            {
                _isValid = false;
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was waiting.");
            }
            
            var advancement = await _workflowDriver.AdvanceAsync(_currentOutcome, _isCurrentCommandFailed);

            if (advancement.Type != GrapheneWorkflowDriverAdvancement.AdvancementType.Progressed)
            {
                _isValid = false;
                throw new ExecutionDriftException(InstanceId, _progression, "The execution was terminated.");
            }

            _currentCommand = advancement.Command;
            
            if (_currentCommand is not GrapheneInvokeActionDriverCommand invokeAction)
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

        public async Task<GrapheneExecutionAdvancement> AdvanceAsync()
        {
            if (!_isValid)
            {
                throw new InvalidOperationException();
            }
            
            if (!_isActive)
            {
                throw new InvalidOperationException();
            }

            if (IsTerminated)
            {
                return IsCompleted ? GrapheneExecutionAdvancement.Completed : GrapheneExecutionAdvancement.Failed;
            }

            if (IsWaiting)
            {
                return GrapheneExecutionAdvancement.Waiting;
            }

            if (_currentCommand == null)
            {
                var advancement = await _workflowDriver.AdvanceAsync(_currentOutcome, _isCurrentCommandFailed);

                switch (advancement.Type)
                {
                    case GrapheneWorkflowDriverAdvancement.AdvancementType.Progressed:
                        _currentCommand = advancement.Command;
                        break;
                    
                    case GrapheneWorkflowDriverAdvancement.AdvancementType.Completed:
                        IsTerminated = true;
                        
                        IsCompleted = true;
                        Result = await _workflowDriver.GetResultAsync();
                    
                        _pendingExecutionEvents.Add(new GrapheneExecutionCompletedExecutionEvent());
                        
                        return GrapheneExecutionAdvancement.Completed;
                    
                    case GrapheneWorkflowDriverAdvancement.AdvancementType.Failed:
                        var failureMessage = advancement.Failure.Message;
                        
                        IsTerminated = true;
                        
                        IsFailed = true;
                        Failure = new StringWireValue(failureMessage);
                        
                        _pendingExecutionEvents.Add(new GrapheneExecutionFailedUnexpectedlyExecutionEvent
                        {
                            FailureMessage = failureMessage
                        });
                        
                        return GrapheneExecutionAdvancement.Failed;
                    
                    case GrapheneWorkflowDriverAdvancement.AdvancementType.Interrupted:
                        _isValid = false;
                        throw new InvalidOperationException();
                    
                    default:
                        throw new InvalidOperationException();
                }
            }

            return await TryHandleCurrentCommandAsync();
        }

        private async Task<GrapheneExecutionAdvancement> TryHandleCurrentCommandAsync()
        {
            switch (_currentCommand)
            {
                case GrapheneInvokeActionDriverCommand invokeAction:
                    var actionName = invokeAction.ActionName;
                    var payload = invokeAction.Payload;
                    
                    var result = await _executionEnvironment.InvokeActionAsync(actionName, payload);
                    var outcomeOrFailure = result.Collapse(outcome => outcome, failure => failure);

                    if (!result.IsLeft && !invokeAction.ShouldPropagateFailure)
                    {
                        IsTerminated = true;
                        IsFailed = true;
                        Failure = outcomeOrFailure;
                        
                        _pendingExecutionEvents.Add(new GrapheneExecutionFailedByActionInvocationExecutionEvent
                        {
                            ActionName = actionName,
                            Failure = outcomeOrFailure
                        });

                        return GrapheneExecutionAdvancement.Failed;
                    }
                    
                    CompleteCurrentCommand(outcomeOrFailure, !result.IsLeft);
                        
                    _pendingExecutionEvents.Add(new GrapheneActionInvokedExecutionEvent
                    {
                        ActionName = actionName,
                        Outcome = outcomeOrFailure,
                        IsFailed = !result.IsLeft
                    });
                    
                    break;
                
                case GrapheneWaitDriverCommand wait:
                    if (!await _workflowDriver.EvaluateWaitConditionAsync())
                    {
                        if (wait.TimeoutInSeconds.HasValue)
                        {
                            try
                            {
                                await _executionEnvironment.RegisterWaitTimeoutAsync(InstanceId, _progression, wait.TimeoutInSeconds.Value);
                            }
                            catch
                            {
                                return GrapheneExecutionAdvancement.Progressible;
                            }
                        }
                        
                        IsWaiting = true;
                    }
                    else
                    {
                        CompleteCurrentCommand(BooleanWireValue.True, false);
                    }
                    
                    _pendingExecutionEvents.Add(new GrapheneWaitingBeganExecutionEvent());
                    
                    break;
                
                default:
                    throw new InvalidOperationException(); 
            }

            return GrapheneExecutionAdvancement.Progressible;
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

    public enum GrapheneExecutionAdvancement
    {
        Progressible = 0,
        Waiting = 1,
        Completed = 2,
        Failed = 3
    }