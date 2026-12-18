namespace Graphene.Core.Execution.Abstractions;

public interface IValueSerializer
{
    byte[] Serialize<TValue>(TValue value);
}