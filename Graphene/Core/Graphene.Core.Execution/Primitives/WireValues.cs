namespace Graphene.Core.Execution.Primitives;

public interface IWireValue
{
    void Delegate(IWireValueHandler handler);
    TOutcome Delegate<TOutcome>(IWireValueHandler<TOutcome> handler);
    void Delegate<THandler>(THandler handler) where THandler : IWireValueHandler;
    TOutcome Delegate<TOutcome, THandler>(THandler handler) where THandler : IWireValueHandler<TOutcome>;
}

public interface IWireValueHandler
{
    void Handle(NullWireValue value);
    void Handle(BooleanWireValue value);
    void Handle(IntegerWireValue value);
    void Handle(DoubleWireValue value);
    void Handle(StringWireValue value);
    void Handle(ArrayWireValue value);
    void Handle(DictionaryWireValue value);
}

public interface IWireValueHandler<out TOutcome>
{
    TOutcome Handle(NullWireValue value);
    TOutcome Handle(BooleanWireValue value);
    TOutcome Handle(IntegerWireValue value);
    TOutcome Handle(DoubleWireValue value);
    TOutcome Handle(StringWireValue value);
    TOutcome Handle(ArrayWireValue value);
    TOutcome Handle(DictionaryWireValue value);
}

public sealed record NullWireValue : IWireValue
{
    public static readonly NullWireValue Instance = new();

    private NullWireValue() { }

    public void Delegate(IWireValueHandler handler) => handler.Handle(this);
    public TOutcome Delegate<TOutcome>(IWireValueHandler<TOutcome> handler) => handler.Handle(this);
    public void Delegate<THandler>(THandler handler) where THandler : IWireValueHandler => handler.Handle(this);
    public TOutcome Delegate<TOutcome, THandler>(THandler handler) where THandler : IWireValueHandler<TOutcome> => handler.Handle(this);
}

public sealed record BooleanWireValue : IWireValue
{
    public static readonly BooleanWireValue True = new(true);
    public static readonly BooleanWireValue False = new(false);

    public readonly bool Value;

    private BooleanWireValue(bool value) => Value = value;

    public static BooleanWireValue From(bool value) => value ? True : False;

    public void Delegate(IWireValueHandler handler) => handler.Handle(this);
    public TOutcome Delegate<TOutcome>(IWireValueHandler<TOutcome> handler) => handler.Handle(this);
    public void Delegate<THandler>(THandler handler) where THandler : IWireValueHandler => handler.Handle(this);
    public TOutcome Delegate<TOutcome, THandler>(THandler handler) where THandler : IWireValueHandler<TOutcome> => handler.Handle(this);
}

public sealed record IntegerWireValue(long Value) : IWireValue
{
    public void Delegate(IWireValueHandler handler) => handler.Handle(this);
    public TOutcome Delegate<TOutcome>(IWireValueHandler<TOutcome> handler) => handler.Handle(this);
    public void Delegate<THandler>(THandler handler) where THandler : IWireValueHandler => handler.Handle(this);
    public TOutcome Delegate<TOutcome, THandler>(THandler handler) where THandler : IWireValueHandler<TOutcome> => handler.Handle(this);
}

public sealed record DoubleWireValue(double Value) : IWireValue
{
    public void Delegate(IWireValueHandler handler) => handler.Handle(this);
    public TOutcome Delegate<TOutcome>(IWireValueHandler<TOutcome> handler) => handler.Handle(this);
    public void Delegate<THandler>(THandler handler) where THandler : IWireValueHandler => handler.Handle(this);
    public TOutcome Delegate<TOutcome, THandler>(THandler handler) where THandler : IWireValueHandler<TOutcome> => handler.Handle(this);
}

public sealed record StringWireValue(string Value) : IWireValue
{
    public void Delegate(IWireValueHandler handler) => handler.Handle(this);
    public TOutcome Delegate<TOutcome>(IWireValueHandler<TOutcome> handler) => handler.Handle(this);
    public void Delegate<THandler>(THandler handler) where THandler : IWireValueHandler => handler.Handle(this);
    public TOutcome Delegate<TOutcome, THandler>(THandler handler) where THandler : IWireValueHandler<TOutcome> => handler.Handle(this);
}

public sealed record ArrayWireValue(IReadOnlyList<IWireValue> Values) : IWireValue
{
    public void Delegate(IWireValueHandler handler) => handler.Handle(this);
    public TOutcome Delegate<TOutcome>(IWireValueHandler<TOutcome> handler) => handler.Handle(this);
    public void Delegate<THandler>(THandler handler) where THandler : IWireValueHandler => handler.Handle(this);
    public TOutcome Delegate<TOutcome, THandler>(THandler handler) where THandler : IWireValueHandler<TOutcome> => handler.Handle(this);
}

public sealed record DictionaryWireValue(IReadOnlyDictionary<string, IWireValue> Values) : IWireValue
{
    public void Delegate(IWireValueHandler handler) => handler.Handle(this);
    public TOutcome Delegate<TOutcome>(IWireValueHandler<TOutcome> handler) => handler.Handle(this);
    public void Delegate<THandler>(THandler handler) where THandler : IWireValueHandler => handler.Handle(this);
    public TOutcome Delegate<TOutcome, THandler>(THandler handler) where THandler : IWireValueHandler<TOutcome> => handler.Handle(this);
}