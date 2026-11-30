using System.Globalization;

namespace DomeEDA;

internal sealed class MessageFactory
{
    private readonly IClock _clock;
    private readonly IEventSerializer _serializer;

    public MessageFactory(IClock clock, IEventSerializer serializer)
    {
        _clock = clock;
        _serializer = serializer;
    }

    public MessageEnvelope Create(object message, MessageKind kind, DeliveryOptions? options)
    {
        Type type = message.GetType();
        _serializer.Register(type);
        Guid messageId = options?.MessageId ?? Guid.NewGuid();
        IMessageContext? ambient = MessageScope.Current;
        Guid correlationId = options?.CorrelationId ?? ambient?.CorrelationId ?? messageId;
        Guid? causationId = options is { OverrideCausationId: true }
            ? options.CausationId
            : ambient?.MessageId;
        DateTimeOffset timestamp = _clock.UtcNow;
        string typeName = _serializer.GetTypeName(type);
        var headers = new Dictionary<string, string>(StringComparer.Ordinal);
        if (options?.Headers is not null)
        {
            foreach (KeyValuePair<string, string> pair in options.Headers)
            {
                headers[pair.Key] = pair.Value;
            }
        }

        headers[MessageHeaders.MessageId] = messageId.ToString("D");
        headers[MessageHeaders.CorrelationId] = correlationId.ToString("D");
        if (causationId is Guid causation)
        {
            headers[MessageHeaders.CausationId] = causation.ToString("D");
        }
        else
        {
            headers.Remove(MessageHeaders.CausationId);
        }

        headers[MessageHeaders.TypeName] = typeName;
        headers[MessageHeaders.Kind] = kind == MessageKind.Command ? "command" : "event";
        headers[MessageHeaders.Timestamp] = timestamp.ToString("o", CultureInfo.InvariantCulture);
        byte[] payload = _serializer.Serialize(message);
        return new MessageEnvelope(messageId, correlationId, causationId, timestamp, typeName, kind, headers, payload);
    }
}
