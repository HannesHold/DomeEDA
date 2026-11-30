<p align="center">
  <img src="assets/icon/domemq-icon-128.png" alt="DomeEDA" width="128" />
</p>

# DomeEDA

DomeEDA is an event-driven application framework for .NET, built on [DomeMQ](https://github.com/HannesHold/DomeMQ). It defines events, commands, handlers, and a handler pipeline, and it ships an in-memory bus plus a DomeMQ transport. The testing package is a small Given/When/Then harness with no xUnit or NUnit dependency.

DomeMQ carries opaque bytes. DomeEDA owns the envelope: message id, correlation id, causation id, timestamp, type name, headers, and a JSON body.

New to event-driven applications? Start with [docs/introduction.md](docs/introduction.md). It explains why events and commands differ, why the envelope ids exist, what the pipeline is for, and why the in-memory bus and the DomeMQ bus implement the same interfaces.

## Features

- Marker types for events (many handlers) and commands (exactly one handler).
- A message envelope and an `IEventSerializer`. The default serializer uses `System.Text.Json`, which is part of the shared framework.
- `IEventBus` and `ICommandBus`: publish, send, and subscribe. Async, with `CancellationToken`.
- A handler registry with explicit instances or a factory delegate. No dependency-injection container.
- A middleware pipeline: logging hook, retry, and dead-letter on the final failure.
- Correlation and causation flow from the message being handled to messages the handler publishes or sends.
- An in-memory bus for local use and tests. Handlers run before publish or send returns.
- `DomeEDA.DomeMQ`, which maps commands onto one DomeMQ queue each and events onto one queue per subscriber.
- `DomeEDA.Testing`: Given/When/Then, a fake clock, and captured-message assertions.

## Requirements

Building requires the .NET 10 SDK. The shipped packages target `net10.0`.

## Packages

| Package | Role |
| --- | --- |
| `DomeEDA.Core` | Events, commands, handlers, pipeline, serializer, in-memory bus. No NuGet dependencies. |
| `DomeEDA.DomeMQ` | DomeMQ transport. References `DomeMQ.Client`. |
| `DomeEDA.Testing` | Scenario harness and fake clock. No test-framework dependency. |

TLS material is not configured in DomeEDA. Pass a `DomeMqClientOptions` through, including `Tls`. DomeMQ reads key material from a file path or an environment variable.

## Layout

```text
DomeEDA.sln
src/DomeEDA.Core       transport-agnostic framework
src/DomeEDA.DomeMQ     DomeMQ bus
src/DomeEDA.Testing    Given/When/Then harness
samples/OrderFlow      runnable sample (not packed)
tests/DomeEDA.Tests    xUnit
docs/introduction.md   why the pieces exist, for readers new to the style
docs/concepts.md       messages, handlers, buses
docs/pipeline.md       logging, retry, dead-letter, correlation
docs/domemq.md         channel mapping
docs/testing.md        the harness
```

## Quick start

```bash
dotnet add package DomeEDA.Core
```

```csharp
using DomeEDA;

var bus = new InMemoryBus();
bus.Subscribe(new PlaceOrderHandler());
bus.Subscribe(new OrderPlacedHandler());

await bus.SendAsync(new PlaceOrder("o-1001", "dome-mug", 2));

sealed record PlaceOrder(string OrderId, string Sku, int Quantity) : ICommand;
sealed record OrderPlaced(string OrderId, string Sku, int Quantity) : IEvent;

sealed class PlaceOrderHandler : CommandHandler<PlaceOrder>
{
    public override async ValueTask HandleAsync(PlaceOrder command, IMessageContext context, CancellationToken cancellationToken)
    {
        await context.Events.PublishAsync(
            new OrderPlaced(command.OrderId, command.Sku, command.Quantity),
            cancellationToken: cancellationToken);
    }
}

sealed class OrderPlacedHandler : EventHandlerBase<OrderPlaced>
{
    public override ValueTask HandleAsync(OrderPlaced message, IMessageContext context, CancellationToken cancellationToken)
    {
        Console.WriteLine($"Placed {message.OrderId}");
        return ValueTask.CompletedTask;
    }
}
```

`samples/OrderFlow` is the same flow as a program. `dotnet run --project samples/OrderFlow` uses the in-memory bus. `--domemq` starts an embedded DomeMQ broker.

## Testing

```bash
dotnet add package DomeEDA.Testing
```

```csharp
using DomeEDA.Testing;

ScenarioResult result = await Scenario.For(bus)
    .Given(new CustomerRegistered("c1", "Ada"))
    .When(new PlaceOrder("o-1001", "dome-mug", 2));

result
    .Published<OrderPlaced>(order => Assert.Equal("o-1001", order.OrderId))
    .SentNothing();
```

`Given` replays prior events. `When` sends the command or publishes the event. The result contains what the handlers produced, not the stimulus and not the given messages. See [docs/testing.md](docs/testing.md).

## DomeMQ

```csharp
await using var bus = await DomeMqBus.ConnectAsync(new DomeMqBusOptions
{
    Client = new DomeMqClientOptions { Host = "127.0.0.1", Port = 5071 }
});

bus.Subscribe("billing", new OrderPlacedHandler());
```

Commands use a queue named `eda.commands.{Type}`. Each event subscription uses `eda.events.{Type}.{subscription}`. The mapping, ownership rules, and at-most-once delivery are in [docs/domemq.md](docs/domemq.md).

## Build and test

```bash
dotnet test DomeEDA.sln -c Release
```

## License

MIT. See [LICENSE](LICENSE). Copyright (c) 2026 Hannes Hold.
