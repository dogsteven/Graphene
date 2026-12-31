namespace Graphene.Core.Execution.Abstractions;

/// <summary>
/// Serializes internal command outcomes produced by the execution engine for driver consumption.
/// </summary>
public interface IValueSerializer
{
    byte[] Serialize<TValue>(TValue value);
}