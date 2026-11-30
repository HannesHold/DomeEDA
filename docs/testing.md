# Testing

The in-memory bus, and why the harness is built on it, is explained in [introduction.md](introduction.md). This page is the harness reference.

`DomeEDA.Testing` references `DomeEDA.Core` only. It does not reference xUnit, NUnit, or FluentAssertions. Assertion failures throw `ScenarioAssertionException`, which any test framework can catch.

The repository's own tests in `tests/DomeEDA.Tests` use xUnit. That dependency stays in the test project.

## Scenario

`Scenario.For(bus)` binds an `InMemoryBus`, because handlers there finish before `When` returns.

```csharp
var bus = new InMemoryBus(new InMemoryBusOptions { Clock = new FakeClock() });
bus.Subscribe(new PlaceOrderHandler());

ScenarioResult result = await Scenario.For(bus)
    .Given(new CustomerRegistered("c1", "Ada"))
    .When(new PlaceOrder("o-1001", "dome-mug", 2));

result
    .Published<OrderPlaced>(order => Assert.Equal("o-1001", order.OrderId))
    .Sent<ReserveStock>();
```

`Given` publishes each event, and those handlers run, before the stimulus. `When` sends a command or publishes an event. A scenario runs once.

The result lists messages produced while the stimulus was handled. It does not include:

- the given events, or anything their handlers published
- the stimulus itself

`Published<T>()` requires at least one event of that type. `Published<T>(assert)` requires exactly one and then runs `assert`. `Sent<T>()` and `Sent<T>(assert)` do the same for commands. `PublishedNothing`, `SentNothing`, and `PublishedInOrder` cover the empty and ordered cases. `EnvelopeOf<T>()` returns the envelope of the single message of that type, which is how a test reads causation or the fake-clock timestamp.

`FakeClock` starts at 2026-01-01Z unless a test passes another time. `Advance` moves it. Pass the same instance to `InMemoryBusOptions.Clock`.

`RecordingLogger` implements `IEdaLogger` and keeps every line. `Contains(level, text)` is a substring check.

## What the harness does not do

It does not wait for a DomeMQ consumer. `DomeMqBus.SendAsync` returns at the broker ack. A test of that bus waits on its own `TaskCompletionSource` inside the handler, or polls `DrainDeadLettersAsync`. The in-memory scenario is the one that fails or passes before `When` returns.

`PublicationLog` on either bus still records what that bus accepted. The scenario reads the in-memory log and hides the stimulus by message id.
