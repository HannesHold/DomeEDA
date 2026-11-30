using DomeMQ.Client;

namespace DomeEDA.DomeMQ;

/// <summary>
/// Connection and naming options for <see cref="DomeMqBus"/>.
/// TLS material is not stored here. Set <see cref="DomeMqClientOptions.Tls"/> on <see cref="Client"/>;
/// DomeMQ reads certificates from a file path or an environment variable.
/// </summary>
public sealed class DomeMqBusOptions
{
    public required DomeMqClientOptions Client { get; init; }

    public IEventSerializer Serializer { get; init; } = new JsonEventSerializer();

    public IClock Clock { get; init; } = SystemClock.Instance;

    public PipelineOptions Pipeline { get; init; } = new();

    public DomeMqChannelNames Channels { get; init; } = new();

    /// <summary>
    /// Subscriber names that live in other processes. A publish pushes one copy to each of these
    /// queues and to every subscription registered on this bus.
    /// </summary>
    public IReadOnlyDictionary<Type, IReadOnlyCollection<string>> RemoteEventSubscribers { get; init; }
        = new Dictionary<Type, IReadOnlyCollection<string>>();

    /// <summary>
    /// When true, and <see cref="PipelineOptions.DeadLetter"/> is null, failed handler attempts are
    /// pushed to <see cref="DomeMqChannelNames.DeadLetter"/> and the consumer keeps running.
    /// The first bus to connect owns that queue and can drain it.
    /// </summary>
    public bool UseDeadLetterChannel { get; init; } = true;

    public PublicationLog? PublicationLog { get; init; }

    /// <summary>How long a consumer waits for the next message. Zero returns immediately.</summary>
    public TimeSpan PopTimeout { get; init; } = TimeSpan.FromMilliseconds(200);

    /// <summary>Upper bound for one pop. DomeMQ accepts 1 through 1024 and returns as soon as one message is available.</summary>
    public int PopBatchSize { get; init; } = 16;
}
