namespace DomeEDA;

/// <summary>Severity for <see cref="IEdaLogger"/>. The core does not reference a logging library.</summary>
public enum EdaLogLevel
{
    Trace = 0,
    Debug = 1,
    Information = 2,
    Warning = 3,
    Error = 4
}

/// <summary>Minimal logging hook. Hosts adapt this to whatever logger they already use.</summary>
public interface IEdaLogger
{
    void Log(EdaLogLevel level, string category, string message, Exception? exception = null);
}

/// <summary>Logger that discards every entry.</summary>
public sealed class NullEdaLogger : IEdaLogger
{
    public static NullEdaLogger Instance { get; } = new();

    public void Log(EdaLogLevel level, string category, string message, Exception? exception = null)
    {
    }
}
