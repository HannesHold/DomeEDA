using System.Text.Json;
using System.Text.Json.Serialization;

namespace DomeEDA;

/// <summary>
/// Serializes message bodies and the envelope that wraps them.
/// Implementations must not require packages outside the shared framework.
/// </summary>
public interface IEventSerializer
{
    /// <summary>Type name written on the envelope. <see cref="MessageTypeName.Of"/> is the default format.</summary>
    string GetTypeName(Type type);

    /// <summary>Remembers a type so <see cref="Deserialize"/> can resolve its type name.</summary>
    void Register(Type type);

    byte[] Serialize(object value);

    object Deserialize(Type type, ReadOnlySpan<byte> payload);

    byte[] SerializeEnvelope(MessageEnvelope envelope);

    /// <summary>Reads an envelope and the typed body. The body is also available as <see cref="MessageEnvelope.Payload"/>.</summary>
    SerializedEnvelope DeserializeEnvelope(ReadOnlySpan<byte> payload);
}

/// <summary>An envelope and the object deserialized from its payload.</summary>
public sealed class SerializedEnvelope
{
    public SerializedEnvelope(MessageEnvelope envelope, object body)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(body);
        Envelope = envelope;
        Body = body;
    }

    public MessageEnvelope Envelope { get; }

    public object Body { get; }
}

/// <summary>JSON envelope and body serializer based on <see cref="System.Text.Json"/>.</summary>
public sealed class JsonEventSerializer : IEventSerializer
{
    private readonly JsonSerializerOptions _options;
    private readonly object _gate = new();
    private readonly Dictionary<string, Type> _types = new(StringComparer.Ordinal);

    public JsonEventSerializer()
        : this(CreateDefaultOptions())
    {
    }

    public JsonEventSerializer(JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
    }

    public static JsonSerializerOptions CreateDefaultOptions()
    {
        return new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            PropertyNameCaseInsensitive = true,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
        };
    }

    public string GetTypeName(Type type) => MessageTypeName.Of(type);

    public void Register(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        lock (_gate)
        {
            _types[GetTypeName(type)] = type;
        }
    }

    public byte[] Serialize(object value)
    {
        ArgumentNullException.ThrowIfNull(value);
        try
        {
            return JsonSerializer.SerializeToUtf8Bytes(value, value.GetType(), _options);
        }
        catch (Exception exception) when (exception is not SerializationException)
        {
            throw new SerializationException($"Failed to serialize {value.GetType().FullName}.", exception);
        }
    }

    public object Deserialize(Type type, ReadOnlySpan<byte> payload)
    {
        ArgumentNullException.ThrowIfNull(type);
        try
        {
            object? value = JsonSerializer.Deserialize(payload, type, _options);
            if (value is null)
            {
                throw new SerializationException($"Deserializer returned null for {type.FullName}.");
            }

            return value;
        }
        catch (Exception exception) when (exception is not SerializationException)
        {
            throw new SerializationException($"Failed to deserialize {type.FullName}.", exception);
        }
    }

    public byte[] SerializeEnvelope(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        using JsonDocument payload = JsonDocument.Parse(envelope.Payload);
        var document = new EnvelopeDocument
        {
            MessageId = envelope.MessageId,
            CorrelationId = envelope.CorrelationId,
            CausationId = envelope.CausationId,
            Timestamp = envelope.Timestamp,
            TypeName = envelope.TypeName,
            Kind = envelope.Kind == MessageKind.Command ? "command" : "event",
            Headers = new Dictionary<string, string>(envelope.Headers, StringComparer.Ordinal),
            Payload = payload.RootElement.Clone()
        };
        return JsonSerializer.SerializeToUtf8Bytes(document, _options);
    }

    public SerializedEnvelope DeserializeEnvelope(ReadOnlySpan<byte> payload)
    {
        EnvelopeDocument? document;
        try
        {
            document = JsonSerializer.Deserialize<EnvelopeDocument>(payload, _options);
        }
        catch (Exception exception)
        {
            throw new SerializationException("The payload is not a DomeEDA envelope.", exception);
        }

        if (document is null || string.IsNullOrWhiteSpace(document.TypeName))
        {
            throw new SerializationException("The envelope is missing a type name.");
        }

        MessageKind kind = document.Kind switch
        {
            "event" => MessageKind.Event,
            "command" => MessageKind.Command,
            _ => throw new SerializationException($"Unknown envelope kind '{document.Kind}'.")
        };
        Type type = Resolve(document.TypeName);
        byte[] bodyBytes = EncodingUtf8(document.Payload.GetRawText());
        object body = Deserialize(type, bodyBytes);
        var headers = document.Headers ?? new Dictionary<string, string>(StringComparer.Ordinal);
        var envelope = new MessageEnvelope(
            document.MessageId,
            document.CorrelationId,
            document.CausationId,
            document.Timestamp,
            document.TypeName,
            kind,
            headers,
            bodyBytes);
        return new SerializedEnvelope(envelope, body);
    }

    private Type Resolve(string typeName)
    {
        lock (_gate)
        {
            if (_types.TryGetValue(typeName, out Type? registered))
            {
                return registered;
            }
        }

        Type? resolved = Type.GetType(typeName, throwOnError: false);
        if (resolved is not null)
        {
            return resolved;
        }

        throw new SerializationException($"Unknown message type '{typeName}'. Register it on the serializer.");
    }

    private static byte[] EncodingUtf8(string text) => System.Text.Encoding.UTF8.GetBytes(text);

    private sealed class EnvelopeDocument
    {
        public Guid MessageId { get; set; }

        public Guid CorrelationId { get; set; }

        public Guid? CausationId { get; set; }

        public DateTimeOffset Timestamp { get; set; }

        public string TypeName { get; set; } = "";

        public string Kind { get; set; } = "";

        public Dictionary<string, string>? Headers { get; set; }

        public JsonElement Payload { get; set; }
    }
}
