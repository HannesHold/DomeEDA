# Concepts

If you want the reasons behind these types, read [introduction.md](introduction.md) first. This page is the reference.

DomeEDA separates the application model from the transport. `DomeEDA.Core` has no NuGet dependencies. `DomeEDA.DomeMQ` is the broker adapter.

## Events and commands

A command has one handler because the work must happen once, in one place. An event has many handlers because the publisher should not decide who reacts. An event is a fact that has happened. Any number of handlers may subscribe, including zero. A publish with no handlers still succeeds.

A command asks for one thing to be done. Exactly one handler may be registered. A second registration throws `DuplicateHandlerException`. Sending a command with no handler throws `HandlerNotFoundException` on the in-memory bus. On DomeMQ the handler's process must subscribe first so that it owns the queue; a send before that fails because the channel does not exist.

Implement `IEvent` or `ICommand`, or derive from `Event` and `Command`. Records and classes both work. The default serializer uses the public constructor and properties of the concrete type.

Handlers implement `IEventHandler<T>` or `ICommandHandler<T>`, or derive from `EventHandlerBase<T>` and `CommandHandler<T>`. The event base class is not named `EventHandler<T>`, because that clashes with `System.EventHandler<T>`. `DelegateEventHandler<T>` and `DelegateCommandHandler<T>` adapt a lambda.

## Envelope

The body is the business data. The envelope is how you connect that data across logs: one id for the message, one id for the whole flow, and one id for the message that caused it. Every accepted message has a `MessageEnvelope`:

| Field | Meaning |
| --- | --- |
| `MessageId` | New id for this message, unless `DeliveryOptions.MessageId` sets one. |
| `CorrelationId` | Conversation id. A root message uses its own message id. A nested message copies the ambient correlation id. |
| `CausationId` | Message id of the message being handled, when there is one. Null for a root message. |
| `Timestamp` | `IClock.UtcNow` at creation. |
| `TypeName` | `Namespace.Type, Assembly`, without version, culture, or public key token. |
| `Kind` | `Event` or `Command`. |
| `Headers` | String map. Standard `MessageHeaders` keys are rewritten so they match the fields above. |
| `Payload` | UTF-8 JSON body from `IEventSerializer`. |

`DeliveryOptions` can set the ids and application headers. Set `OverrideCausationId` to store `CausationId` as given, including null.

## Buses

Handlers depend on these interfaces, not on a broker, so the same class runs on the in-memory bus in tests and on DomeMQ in production. `IEventBus` publishes and subscribes. `ICommandBus` sends and subscribes. `InMemoryBus` and `DomeMqBus` implement both, so a handler can publish and send through `IMessageContext`.

```csharp
await context.Events.PublishAsync(new OrderPlaced(id), cancellationToken);
await context.Commands.SendAsync(new ReserveStock(id), cancellationToken);
```

The in-memory bus invokes handlers on the caller before `PublishAsync` or `SendAsync` returns. Nested messages run inline. The DomeMQ bus returns when the broker has accepted the push. Handlers run on the consumer that owns the channel.

## Registry

`HandlerRegistry` stores handlers without a container.

- `Register(handler)` keeps that instance.
- `Register(factory)` calls the factory once per delivery, not once per retry. The same instance is retried.

`InMemoryBus.Subscribe` and `InMemoryBus.Handlers` use the same registry. Disposing the subscription removes it. A removed command handler can be replaced.

On `DomeMqBus`, subscribe through the bus. Registering only on `Handlers` does not create a channel, so the broker will never deliver that message.

## Serializer

`IEventSerializer` serializes a body and the envelope around it. `JsonEventSerializer` is the default. It uses `System.Text.Json` with camel-case property names.

Register types with `Register(typeof(T))` when a process will deserialize them. Subscribing registers the handled type. `Type.GetType` is also tried for a type name whose assembly is already loaded.

The envelope JSON looks like this:

```json
{
  "messageId": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
  "correlationId": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
  "causationId": null,
  "timestamp": "2026-06-01T12:00:00+00:00",
  "typeName": "Sample.OrderPlaced, Sample",
  "kind": "event",
  "headers": { "tenant": "acme" },
  "payload": { "orderId": "o-1001", "sku": "dome-mug", "quantity": 2 }
}
```

## Clock

`IClock` supplies timestamps. `SystemClock` reads `DateTimeOffset.UtcNow`. Tests use `FakeClock` from `DomeEDA.Testing`.

## What a handler sees

`IMessageContext` exposes the envelope, the ids, the headers, the cancellation token, and the buses used for outgoing messages. Outgoing messages inherit correlation and causation only while the handler is running. `MessageScope.Current` is that ambient context.
