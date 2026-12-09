namespace Graphene.Core.Execution.Primitives;

public interface IEitherValue<TLeftValue, TRightValue>
{
    bool IsLeft { get; }
    
    LeftEitherValue<TLeftValue, TRightValue>? CastLeft();
    RightEitherValue<TLeftValue, TRightValue>? CastRight();

    IEitherValue<TMappedLeftValue, TRightValue> MapLeft<TMappedLeftValue>(Func<TLeftValue, TMappedLeftValue> map);
    IEitherValue<TLeftValue, TMappedRightValue> MapRight<TMappedRightValue>(Func<TRightValue, TMappedRightValue> map);

    void Act(Action<TLeftValue>? actLeft, Action<TRightValue>? actRight);
    TOutcome Collapse<TOutcome>(Func<TLeftValue, TOutcome> collapseLeft, Func<TRightValue, TOutcome> collapseRight);
}

public sealed record LeftEitherValue<TLeftValue, TRightValue>(TLeftValue Value) : IEitherValue<TLeftValue, TRightValue>
{
    public bool IsLeft => true;

    public LeftEitherValue<TLeftValue, TRightValue> CastLeft() => this;
    public RightEitherValue<TLeftValue, TRightValue>? CastRight() => null;

    public IEitherValue<TMappedLeftValue, TRightValue> MapLeft<TMappedLeftValue>(Func<TLeftValue, TMappedLeftValue> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        return new LeftEitherValue<TMappedLeftValue, TRightValue>(map(Value));
    }

    public IEitherValue<TLeftValue, TMappedRightValue> MapRight<TMappedRightValue>(Func<TRightValue, TMappedRightValue> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        return new LeftEitherValue<TLeftValue, TMappedRightValue>(Value);
    }

    public void Act(Action<TLeftValue>? actLeft, Action<TRightValue>? actRight) => actLeft?.Invoke(Value);

    public TOutcome Collapse<TOutcome>(Func<TLeftValue, TOutcome> collapseLeft, Func<TRightValue, TOutcome> collapseRight)
    {
        ArgumentNullException.ThrowIfNull(collapseLeft);
        ArgumentNullException.ThrowIfNull(collapseRight);
        return collapseLeft(Value);
    }
}

public sealed record RightEitherValue<TLeftValue, TRightValue>(TRightValue Value) : IEitherValue<TLeftValue, TRightValue>
{
    public bool IsLeft => false;

    public LeftEitherValue<TLeftValue, TRightValue>? CastLeft() => null;
    public RightEitherValue<TLeftValue, TRightValue> CastRight() => this;

    public IEitherValue<TLeftValue, TMappedRightValue> MapRight<TMappedRightValue>(Func<TRightValue, TMappedRightValue> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        return new RightEitherValue<TLeftValue, TMappedRightValue>(map(Value));
    }

    public IEitherValue<TMappedLeftValue, TRightValue> MapLeft<TMappedLeftValue>(Func<TLeftValue, TMappedLeftValue> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        return new RightEitherValue<TMappedLeftValue, TRightValue>(Value);
    }

    public void Act(Action<TLeftValue>? actLeft, Action<TRightValue>? actRight) => actRight?.Invoke(Value);

    public TOutcome Collapse<TOutcome>(Func<TLeftValue, TOutcome> collapseLeft, Func<TRightValue, TOutcome> collapseRight)
    {
        ArgumentNullException.ThrowIfNull(collapseLeft);
        ArgumentNullException.ThrowIfNull(collapseRight);
        return collapseRight(Value);
    }
}