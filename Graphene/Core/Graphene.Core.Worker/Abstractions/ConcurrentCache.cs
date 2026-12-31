namespace Graphene.Core.Worker.Abstractions;

public interface IConcurrentCache<in TKey, TValue> where TValue : class
{
    TValue? Read(TKey key);

    void Insert(TKey key, TValue value);
    void Remove(TKey key);

    IReadOnlyCollection<TValue> Drain();
}

public interface IConcurrentCacheFactory<in TKey, TValue> where TValue : class
{
    IConcurrentCache<TKey, TValue> Create();
}
