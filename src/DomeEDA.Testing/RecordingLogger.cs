namespace DomeEDA.Testing;

/// <summary>Logger that keeps every entry for assertions.</summary>
public sealed class RecordingLogger : IEdaLogger
{
    private readonly List<LogEntry> _entries = [];
    private readonly object _gate = new();

    public IReadOnlyList<LogEntry> Entries
    {
        get
        {
            lock (_gate)
            {
                return _entries.ToArray();
            }
        }
    }

    public void Log(EdaLogLevel level, string category, string message, Exception? exception = null)
    {
        ArgumentNullException.ThrowIfNull(message);
        lock (_gate)
        {
            _entries.Add(new LogEntry(level, category, message, exception));
        }
    }

    public bool Contains(EdaLogLevel level, string text)
    {
        lock (_gate)
        {
            foreach (LogEntry entry in _entries)
            {
                if (entry.Level == level && entry.Message.Contains(text, StringComparison.Ordinal))
                {
                    return true;
                }
            }
        }

        return false;
    }
}

/// <summary>One call to <see cref="IEdaLogger.Log"/>.</summary>
public sealed record LogEntry(EdaLogLevel Level, string Category, string Message, Exception? Exception);
