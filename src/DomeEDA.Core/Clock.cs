namespace DomeEDA;

/// <summary>Clock used for envelope timestamps. Tests supply a fake through <c>DomeEDA.Testing</c>.</summary>
public interface IClock
{
    DateTimeOffset UtcNow { get; }
}

/// <summary>Clock that reads <see cref="DateTimeOffset.UtcNow"/>.</summary>
public sealed class SystemClock : IClock
{
    public static SystemClock Instance { get; } = new();

    public DateTimeOffset UtcNow => DateTimeOffset.UtcNow;
}
