namespace DomeEDA;

/// <summary>Marker for a fact that has happened. An event may have many handlers.</summary>
public interface IEvent
{
}

/// <summary>Marker for a request to do one thing. A command has exactly one handler.</summary>
public interface ICommand
{
}

/// <summary>Optional base type for events. Implementing <see cref="IEvent"/> directly is equivalent.</summary>
public abstract class Event : IEvent
{
}

/// <summary>Optional base type for commands. Implementing <see cref="ICommand"/> directly is equivalent.</summary>
public abstract class Command : ICommand
{
}

/// <summary>Whether an envelope carries an event or a command.</summary>
public enum MessageKind
{
    /// <summary>A published fact.</summary>
    Event = 1,

    /// <summary>A sent command.</summary>
    Command = 2
}

/// <summary>Header names DomeEDA writes on every envelope. Application headers use other names.</summary>
public static class MessageHeaders
{
    public const string MessageId = "domeeda-message-id";

    public const string CorrelationId = "domeeda-correlation-id";

    public const string CausationId = "domeeda-causation-id";

    public const string TypeName = "domeeda-type";

    public const string Kind = "domeeda-kind";

    public const string Timestamp = "domeeda-timestamp";

    public const string DeadLetterError = "domeeda-error";

    public const string DeadLetterErrorType = "domeeda-error-type";

    public const string DeadLetterAttempts = "domeeda-attempts";
}

/// <summary>
/// Metadata carried with one event or command. <see cref="Payload"/> is the serialized body.
/// The typed object is passed to handlers separately and is not stored here.
/// </summary>
public sealed class MessageEnvelope
{
    public MessageEnvelope(
        Guid messageId,
        Guid correlationId,
        Guid? causationId,
        DateTimeOffset timestamp,
        string typeName,
        MessageKind kind,
        IReadOnlyDictionary<string, string> headers,
        ReadOnlyMemory<byte> payload)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(typeName);
        ArgumentNullException.ThrowIfNull(headers);
        MessageId = messageId;
        CorrelationId = correlationId;
        CausationId = causationId;
        Timestamp = timestamp;
        TypeName = typeName;
        Kind = kind;
        Headers = headers;
        Payload = payload;
    }

    public Guid MessageId { get; }

    public Guid CorrelationId { get; }

    public Guid? CausationId { get; }

    public DateTimeOffset Timestamp { get; }

    public string TypeName { get; }

    public MessageKind Kind { get; }

    public IReadOnlyDictionary<string, string> Headers { get; }

    /// <summary>UTF-8 JSON (or another serializer's bytes) of the message body.</summary>
    public ReadOnlyMemory<byte> Payload { get; }

    /// <summary>Returns a copy with a replaced header map. The body and identity fields stay the same.</summary>
    public MessageEnvelope WithHeaders(IReadOnlyDictionary<string, string> headers)
    {
        ArgumentNullException.ThrowIfNull(headers);
        return new MessageEnvelope(MessageId, CorrelationId, CausationId, Timestamp, TypeName, Kind, headers, Payload);
    }
}

/// <summary>Optional overrides applied when a message is published or sent.</summary>
public sealed class DeliveryOptions
{
    public Guid? MessageId { get; init; }

    public Guid? CorrelationId { get; init; }

    /// <summary>Used only when <see cref="OverrideCausationId"/> is true. Null clears the inherited causation id.</summary>
    public Guid? CausationId { get; init; }

    /// <summary>
    /// When false, the causation id is the ambient message id while a handler is running, otherwise null.
    /// When true, <see cref="CausationId"/> is stored as given.
    /// </summary>
    public bool OverrideCausationId { get; init; }

    /// <summary>Application headers. Standard <see cref="MessageHeaders"/> keys are rewritten to match the envelope.</summary>
    public IReadOnlyDictionary<string, string>? Headers { get; init; }
}

/// <summary>One message observed by a <see cref="PublicationLog"/>.</summary>
public sealed class CapturedMessage
{
    public CapturedMessage(MessageEnvelope envelope, object body)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(body);
        Envelope = envelope;
        Body = body;
    }

    public MessageEnvelope Envelope { get; }

    public object Body { get; }
}
