namespace Graphene.Core.Execution.Exceptions;

public class ExecutionShutdownException : Exception
{
    public ExecutionShutdownException() : base("The execution is not active.") { }
}