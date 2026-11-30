# DomeMQ mapping

The short version of these trade-offs, including why each subscriber gets its own queue and why delivery is at most once, is in [introduction.md](introduction.md). This page is the mapping reference.

`DomeEDA.DomeMQ` references `DomeMQ.Client`. It does not embed a broker. An application that wants an in-process broker references `DomeMQ.Server` itself, as `samples/OrderFlow` does when run with `--domemq`.

DomeMQ channels are owned by the connection that creates them. Any connection may push. Only the owner may pop. There are no competing consumers on one channel. A `Pop` also occupies that connection until it returns, so a consumer never pushes on the same connection it pops from. Each subscription has its own client. Publishes and sends use a separate publisher client.

## Commands

A command has one handler, so it has one queue.

| | |
| --- | --- |
| Kind | `Queue` (first in, first out) |
| Default name | `eda.commands.{Namespace.Type}` |
| Owner | The process that calls `Subscribe` for that command |
| Senders | Push the envelope bytes. They do not create the channel. |

`{Namespace.Type}` is `MessageTypeName.ChannelSegment`: the full name, with `+` and other non-identifier characters replaced by `_`. The complete channel name must be at most 256 bytes.

Subscribe before the first send. `SendAsync` returns when the broker accepts the push, not when the handler finishes. If the channel does not exist, send throws `DomeEdaException` and tells you to subscribe first.

```csharp
bus.Subscribe(new PlaceOrderHandler());
await bus.SendAsync(new PlaceOrder("o-1001", "dome-mug", 2));
```

## Events

An event can have many handlers, and each handler may live in another process. Each subscription therefore owns a private queue. The publisher pushes one copy to every known subscriber. That is fan-out, not competing consumers.

| | |
| --- | --- |
| Kind | `Queue`, so each subscriber sees that event type in arrival order |
| Default name | `eda.events.{Namespace.Type}.{subscription}` |
| Owner | The connection that subscribed with that name |
| Publishers | Push the same envelope to each subscription name |

Subscription names may contain letters, digits, `.`, `_`, and `-`.

```csharp
handlerBus.Subscribe("billing", new BillingHandler());
```

A publisher in another process lists that name:

```csharp
await using var sender = await DomeMqBus.ConnectAsync(new DomeMqBusOptions
{
    Client = clientOptions,
    RemoteEventSubscribers = new Dictionary<Type, IReadOnlyCollection<string>>
    {
        [typeof(OrderPlaced)] = ["billing", "warehouse"]
    }
});
```

Names registered on the same bus are included automatically. Remote names and local names are de-duplicated. A publish with no names is recorded and not pushed.

`Subscribe(handler)` without a name uses the handler type name, with a generic arity marker removed. Two delegate handlers therefore need explicit names, because both would otherwise be called `DelegateEventHandler`.

`IEventBus.Subscribe(factory)` uses the event type's short name. Pass an explicit subscription name when more than one factory handles that event.

## Wire format

The DomeMQ payload is the JSON envelope from `IEventSerializer.SerializeEnvelope`. The content type is `application/vnd.domeeda+json`. DomeMQ does not interpret it.

Handlers on the consumer side deserialize a new object. They do not see the publisher's instance.

## Delivery

`Pop` removes the message before the handler runs. If the process stops after the pop and before the handler finishes, the message is gone. Retries and the dead-letter queue run in process after the pop, so a handler exception can still be retried and then dead-lettered. They do not put the bytes back on the original channel.

This is at-most-once delivery.

## Dead letter

The default dead-letter queue is `eda.dead-letter`, also a `Queue`. The first `DomeMqBus` to connect with `UseDeadLetterChannel` left at its default owns it. Later buses push to it and do not pop it. The owner calls `DrainDeadLettersAsync`.

Failed handler attempts are swallowed on this transport so one bad message does not stop the subscription. The in-memory bus does the opposite unless `SwallowAfterDeadLetter` is set: the caller sees the exception.

## TLS and client options

`DomeMqBusOptions.Client` is a `DomeMqClientOptions`. The bus copies it onto the publisher client and onto each consumer client, and it sets a distinct `ClientName`. `Tls` is passed through unchanged.

DomeMQ already refuses inline key material. Set `Tls.CertificatePath` and `Tls.KeyPath`, or `Tls.PfxPath`, and set pins with `ServerPinOptions.CertificateFile` or `ServerPinOptions.CertificateEnv`. DomeEDA does not add a place to paste a PEM or a password.

## Naming overrides

Replace `DomeMqChannelNames.Command`, `Event`, or `DeadLetter` when the defaults do not fit. The bus still checks that the resulting name is non-empty and at most 256 bytes.

```csharp
new DomeMqChannelNames
{
    Command = type => "cmd." + type.Name,
    Event = (type, subscription) => "evt." + type.Name + "." + subscription
}
```

## Connections

`ConnectAsync` opens the publisher and, when this bus will own the dead-letter queue, one more client that creates it. Each `Subscribe` opens another client, creates the queue, and starts a pop loop. Disposing the subscription stops that loop. Disposing the bus stops every loop and closes every client.
