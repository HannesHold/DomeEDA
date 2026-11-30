using System.Globalization;
using DomeMQ.Client;

namespace DomeEDA.DomeMQ;

/// <summary>A dead letter popped from the DomeMQ dead-letter queue.</summary>
public sealed class DeadLetterMessage
{
    public required MessageEnvelope Envelope { get; init; }

    public required string Error { get; init; }

    public required string ErrorType { get; init; }

    public required int Attempts { get; init; }
}

internal sealed class DomeMqDeadLetterSink : IDeadLetterSink
{
    private readonly DomeMqClient _publisher;
    private readonly IEventSerializer _serializer;
    private readonly string _channel;
    private readonly PushOptions _push;

    public DomeMqDeadLetterSink(DomeMqClient publisher, IEventSerializer serializer, string channel, PushOptions push)
    {
        _publisher = publisher;
        _serializer = serializer;
        _channel = channel;
        _push = push;
    }

    public async ValueTask WriteAsync(DeadLetter letter, CancellationToken cancellationToken)
    {
        var headers = new Dictionary<string, string>(letter.Envelope.Headers, StringComparer.Ordinal)
        {
            [MessageHeaders.DeadLetterError] = letter.Error.Message,
            [MessageHeaders.DeadLetterErrorType] = letter.Error.GetType().FullName ?? letter.Error.GetType().Name,
            [MessageHeaders.DeadLetterAttempts] = letter.Attempts.ToString(CultureInfo.InvariantCulture)
        };
        MessageEnvelope enriched = letter.Envelope.WithHeaders(headers);
        byte[] bytes = _serializer.SerializeEnvelope(enriched);
        await _publisher.PushAsync(_channel, bytes, _push, cancellationToken).ConfigureAwait(false);
    }
}
