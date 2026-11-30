namespace DomeEDA.Testing;

/// <summary>Clock whose time changes only when a test moves it.</summary>
public sealed class FakeClock : IClock
{
    public FakeClock()
        : this(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero))
    {
    }

    public FakeClock(DateTimeOffset start)
    {
        UtcNow = start;
    }

    public DateTimeOffset UtcNow { get; set; }

    public void Advance(TimeSpan delta)
    {
        UtcNow += delta;
    }
}
