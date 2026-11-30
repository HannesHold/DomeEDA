using System.Text;

namespace DomeEDA.Tests;

public class SerializerTests
{
    [Fact]
    public async Task RoundTrip_PreservesEnvelopeAndBody()
    {
        var clock = new FakeClock(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));
        var serializer = new JsonEventSerializer();
        var bus = new InMemoryBus(new InMemoryBusOptions
        {
            Clock = clock,
            Serializer = serializer
        });
        var messageId = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        var correlationId = Guid.Parse("11111111-2222-3333-4444-555555555555");
        bus.Subscribe(new DelegateEventHandler<OrderPlaced>((_, _) => { }));
        await bus.PublishAsync(
            new OrderPlaced("o1", "sku", 2),
            new DeliveryOptions
            {
                MessageId = messageId,
                CorrelationId = correlationId,
                Headers = new Dictionary<string, string> { ["tenant"] = "acme" }
            });

        CapturedMessage captured = Assert.Single(bus.Publications.Snapshot());
        byte[] bytes = serializer.SerializeEnvelope(captured.Envelope);
        SerializedEnvelope decoded = serializer.DeserializeEnvelope(bytes);

        Assert.Equal(messageId, decoded.Envelope.MessageId);
        Assert.Equal(correlationId, decoded.Envelope.CorrelationId);
        Assert.Null(decoded.Envelope.CausationId);
        Assert.Equal(clock.UtcNow, decoded.Envelope.Timestamp);
        Assert.Equal(MessageKind.Event, decoded.Envelope.Kind);
        Assert.Equal("acme", decoded.Envelope.Headers["tenant"]);
        OrderPlaced body = Assert.IsType<OrderPlaced>(decoded.Body);
        Assert.Equal("o1", body.OrderId);
        Assert.Equal(2, body.Quantity);
    }

    [Fact]
    public void Deserialize_UnknownType_Throws()
    {
        var serializer = new JsonEventSerializer();
        string json = """
            {
              "messageId": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
              "correlationId": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
              "timestamp": "2026-06-01T12:00:00+00:00",
              "typeName": "Missing.Type, Missing",
              "kind": "event",
              "headers": {},
              "payload": {}
            }
            """;
        byte[] bytes = Encoding.UTF8.GetBytes(json);
        SerializationException exception = Assert.Throws<SerializationException>(() => serializer.DeserializeEnvelope(bytes));
        Assert.Contains("Missing.Type", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void TypeName_OmitsVersionAndSanitizesChannelSegment()
    {
        string name = MessageTypeName.Of(typeof(OrderPlaced));
        Assert.Equal("DomeEDA.Tests.OrderPlaced, DomeEDA.Tests", name);
        Assert.DoesNotContain("Version", name, StringComparison.Ordinal);
        string segment = MessageTypeName.ChannelSegment(typeof(Dictionary<string, int>));
        Assert.DoesNotContain("`", segment, StringComparison.Ordinal);
        Assert.DoesNotContain("+", MessageTypeName.ChannelSegment(typeof(Noted)), StringComparison.Ordinal);
    }
}
