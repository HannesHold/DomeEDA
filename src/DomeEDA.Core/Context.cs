namespace DomeEDA;

/// <summary>Ambient information for the message currently being handled.</summary>
public interface IMessageContext
{
    MessageEnvelope Envelope { get; }

    Guid MessageId { get; }

    Guid CorrelationId { get; }

    Guid? CausationId { get; }

    DateTimeOffset Timestamp { get; }

    IReadOnlyDictionary<string, string> Headers { get; }

    /// <summary>Bus handlers use to publish events. Nested publishes inherit correlation and causation.</summary>
    IEventBus Events { get; }

    /// <summary>Bus handlers use to send commands. Nested sends inherit correlation and causation.</summary>
    ICommandBus Commands { get; }

    CancellationToken CancellationToken { get; }
}

/// <summary>
/// Ambient handler context. Outgoing messages copy <see cref="IMessageContext.CorrelationId"/> and
/// set their causation id to <see cref="IMessageContext.MessageId"/>.
/// </summary>
public static class MessageScope
{
    private static readonly AsyncLocal<IMessageContext?> Ambient = new();

    public static IMessageContext? Current => Ambient.Value;

    internal static IDisposable Push(IMessageContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        IMessageContext? previous = Ambient.Value;
        Ambient.Value = context;
        return new Pop(previous);
    }

    private sealed class Pop(IMessageContext? previous) : IDisposable
    {
        public void Dispose() => Ambient.Value = previous;
    }
}

internal sealed class MessageContext : IMessageContext
{
    public MessageContext(MessageEnvelope envelope, IEventBus events, ICommandBus commands, CancellationToken cancellationToken)
    {
        Envelope = envelope;
        Events = events;
        Commands = commands;
        CancellationToken = cancellationToken;
    }

    public MessageEnvelope Envelope { get; }

    public Guid MessageId => Envelope.MessageId;

    public Guid CorrelationId => Envelope.CorrelationId;

    public Guid? CausationId => Envelope.CausationId;

    public DateTimeOffset Timestamp => Envelope.Timestamp;

    public IReadOnlyDictionary<string, string> Headers => Envelope.Headers;

    public IEventBus Events { get; }

    public ICommandBus Commands { get; }

    public CancellationToken CancellationToken { get; }
}
