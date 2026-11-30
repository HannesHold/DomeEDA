namespace DomeEDA;

/// <summary>Receives every event and command a bus accepts.</summary>
public interface IPublicationLog
{
    void Record(CapturedMessage message);
}

/// <summary>In-memory publication log used by the in-memory bus and the test harness.</summary>
public sealed class PublicationLog : IPublicationLog
{
    private readonly List<CapturedMessage> _messages = [];
    private readonly object _gate = new();

    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _messages.Count;
            }
        }
    }

    public void Record(CapturedMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        lock (_gate)
        {
            _messages.Add(message);
        }
    }

    public IReadOnlyList<CapturedMessage> Snapshot()
    {
        lock (_gate)
        {
            return _messages.ToArray();
        }
    }

    public IReadOnlyList<CapturedMessage> Since(int mark)
    {
        lock (_gate)
        {
            if (mark >= _messages.Count)
            {
                return [];
            }

            if (mark <= 0)
            {
                return _messages.ToArray();
            }

            var slice = new CapturedMessage[_messages.Count - mark];
            _messages.CopyTo(mark, slice, 0, slice.Length);
            return slice;
        }
    }

    public void Clear()
    {
        lock (_gate)
        {
            _messages.Clear();
        }
    }
}
