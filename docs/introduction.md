# Introduction

This page is for a developer who has not built an event-driven application before. It explains why DomeEDA is shaped the way it is. The field-by-field reference is [concepts.md](concepts.md), the pipeline settings are [pipeline.md](pipeline.md), the broker mapping is [domemq.md](domemq.md), and the test harness is [testing.md](testing.md).

An event-driven application does not call the next step directly. Something happens, a message is published, and whoever cares handles it. The sender does not need a reference to those handlers. That split is what lets you test one handler without starting the others, and what lets a second process subscribe later without changing the publisher.

DomeEDA is that model for .NET. Your code talks to `IEventBus` and `ICommandBus`. The in-memory bus runs the handlers in-process. `DomeMqBus` puts the same messages on [DomeMQ](https://github.com/HannesHold/DomeMQ). The handlers do not change when you swap the bus.

## Events and commands

A **command** is a request to do one thing. "Place this order." Exactly one handler is registered for it. If two pieces of code both believed they were the place-order handler, the order would be charged twice or not at all, and you would not know which. DomeEDA throws if you register a second handler.

An **event** is a fact that has already happened. "The order was placed." Zero, one, or many handlers may listen. Billing, the warehouse, and a confirmation email can each subscribe, and the code that placed the order does not name them. A new listener is another `Subscribe`, not a change to the publisher. Publishing an event that nobody handles is still success: the fact was recorded, and a listener can be added later.

Use a command when you need one specific outcome and a single place that owns it. Use an event when other parts of the system should be able to react, including parts that do not exist yet.

```csharp
using DomeEDA;

public sealed record PlaceOrder(string OrderId, string Sku, int Quantity) : ICommand;
public sealed record OrderPlaced(string OrderId, string Sku, int Quantity) : IEvent;
public sealed record ReserveStock(string OrderId, string Sku, int Quantity) : ICommand;

public sealed class PlaceOrderHandler : CommandHandler<PlaceOrder>
{
    public override async ValueTask HandleAsync(
        PlaceOrder command,
        IMessageContext context,
        CancellationToken cancellationToken)
    {
        await context.Events.PublishAsync(
            new OrderPlaced(command.OrderId, command.Sku, command.Quantity),
            cancellationToken: cancellationToken);
    }
}

public sealed class OrderPlacedHandler : EventHandlerBase<OrderPlaced>
{
    public override async ValueTask HandleAsync(
        OrderPlaced message,
        IMessageContext context,
        CancellationToken cancellationToken)
    {
        await context.Commands.SendAsync(
            new ReserveStock(message.OrderId, message.Sku, message.Quantity),
            cancellationToken: cancellationToken);
    }
}
```

`PlaceOrder` is a command, so one handler runs. It publishes `OrderPlaced` because the fact is now true and other handlers may care. The warehouse handler turns that fact into `ReserveStock`, which is a command again: exactly one handler should reserve the stock.

Handlers publish and send through `IMessageContext`, not through a bus field they captured in the constructor. The context is the bus that delivered this message, and it is what copies the ids described next.

## The envelope

The body of a message is the business data (`OrderId`, `Sku`, `Quantity`). The envelope is everything you need when the body is not enough to understand what happened. Every accepted message has a `MessageEnvelope`:

| Field | What it answers |
| --- | --- |
| `MessageId` | Which message is this? |
| `CorrelationId` | Which conversation does it belong to? |
| `CausationId` | Which earlier message caused it? |
| `Timestamp` | When was it created? |
| `TypeName` | Which CLR type is the body? |
| `Headers` | What extra string metadata came along? |

`MessageId` is a new guid for this message. You can log it, find that one line later, and point other messages at it.

`CorrelationId` groups a whole flow. A root message, one that was not published from inside a handler, uses its own message id as the correlation id. Every message published or sent while that handler runs copies the same correlation id, and so do the messages those handlers produce. Filter the logs by one correlation id and you see the place-order command, the order-placed event, and the reserve-stock command together, even if they were handled in different processes minutes apart.

`CausationId` is the message id of the message that was being handled when this one was created. It is null on a root message. Follow it backwards and you get the cause chain: C was caused by B, B was caused by A.

Those two ids answer different questions. Correlation is "show me everything about this order." Causation is "what led to this exact message?"

Here is the chain for the handlers above. The letters stand for the guids DomeEDA assigns. You do not set them yourself.

```text
PlaceOrder        MessageId=A  CorrelationId=A  CausationId=(none)
  OrderPlaced     MessageId=B  CorrelationId=A  CausationId=A
    ReserveStock  MessageId=C  CorrelationId=A  CausationId=B
```

A caused B caused C. All three share correlation A, so a log search for A returns the whole order flow. B's causation id is A, because the place-order handler published it. C's causation id is B, not A, because the order-placed handler sent it. The chain is A → B → C, not a star with everything pointing at A.

This is the same information the handler can read:

```csharp
public sealed class TracingHandler : EventHandlerBase<OrderPlaced>
{
    public override ValueTask HandleAsync(
        OrderPlaced message,
        IMessageContext context,
        CancellationToken cancellationToken)
    {
        // context.MessageId      is B
        // context.CorrelationId  is A, the same value PlaceOrder carried
        // context.CausationId    is A, the MessageId of PlaceOrder
        Console.WriteLine($"{context.CorrelationId:D} {context.CausationId:D} {context.MessageId:D}");
        return ValueTask.CompletedTask;
    }
}
```

The copy happens only while the handler is running. `MessageScope` holds the current `IMessageContext`, and `PublishAsync` / `SendAsync` read it. A publish from outside any handler starts a new root: a new message id, that id as the correlation id, and no causation id.

`DeliveryOptions` can override the ids when a test or a gateway must force them. Leave it unset in application code so the chain stays honest.

## The pipeline

A handler rarely wants to talk to the bus with no safety around it. The database might blip. You will want a log line. A message that fails for good should not vanish. DomeEDA runs each handler through a pipeline of middleware. Each step calls the next one. The handler is the last step.

The default order, outside in, is:

1. **Dead letter**, if you configured a sink. It sees the failure only after retries are exhausted.
2. **Logging.** A line when handling starts, a line when it succeeds, an error line when it fails.
3. **Retry**, if the policy allows more than one attempt.
4. **Your middleware**, from `PipelineOptions.Additional`, in the order you added it.
5. **The handler**, inside the correlation scope described above.

### Retry

Retry exists for failures that will probably go away. A database connection that is refused for a second, a timeout talking to a service that is restarting, a deadlock that the next attempt will not hit. Without retry, that one blip dead-letters a message the handler would have processed a moment later. With retry, the same handler instance runs again, up to `MaxAttempts` times, waiting `Delay` between failures.

```csharp
using DomeEDA;

var bus = new InMemoryBus(new InMemoryBusOptions
{
    Pipeline = new PipelineOptions
    {
        Retry = RetryPolicy.Fixed(3, TimeSpan.FromMilliseconds(200))
    }
});
```

`Fixed(3, 200ms)` means three tries total, not three retries after the first. `ShouldRetry` can limit that to exceptions you know are transient, so a validation error is not attempted three times. `OperationCanceledException` is never retried: the caller asked to stop. Use a delay of zero in unit tests so they stay fast.

### Logging

You want to see which message ran and whether it worked, without DomeEDA taking a dependency on a logging library. `IEdaLogger` is a single method: level, category, message, optional exception. `LoggingMiddleware` writes "Handling …" before the rest of the pipeline and "Failed …" with the exception if a later step throws. Point `PipelineOptions.Logger` at an adapter for whatever logger you already use. `NullEdaLogger` discards everything. `RecordingLogger` in `DomeEDA.Testing` keeps the lines so a test can assert on them.

The log line includes the message id. Combined with the correlation id on the envelope, that is how you jump from one error line to the rest of the order flow.

### Dead letter

Retry eventually stops. The message still failed, and throwing it away means the order was never reserved and you have no record of why. A dead-letter sink stores the envelope, the message, the exception, and how many attempts ran. You can inspect that list, fix the bug or the data, and send or publish the message again yourself. DomeEDA does not hide a replay button. The sink is the record you replay from.

```csharp
using DomeEDA;

var sink = new InMemoryDeadLetterSink();
var bus = new InMemoryBus(new InMemoryBusOptions
{
    Pipeline = new PipelineOptions
    {
        Retry = RetryPolicy.Fixed(3, TimeSpan.Zero),
        DeadLetter = sink
    }
});
```

On the in-memory bus the exception is still thrown to the caller after it is stored, unless `SwallowAfterDeadLetter` is true. On `DomeMqBus` the default sink is the `eda.dead-letter` queue, and the consumer swallows the failure so one bad message does not stop the subscription. `DrainDeadLettersAsync` reads that queue. The headers `domeeda-error`, `domeeda-error-type`, and `domeeda-attempts` say what went wrong.

### Your own middleware

Implement `IMessageMiddleware` and add it to `PipelineOptions.Additional`. It runs after retry has decided to make an attempt, and immediately before the handler, so a timing middleware measures one attempt rather than the whole retry loop.

```csharp
using DomeEDA;

public sealed class TimingMiddleware : IMessageMiddleware
{
    public async ValueTask InvokeAsync(
        DispatchContext context,
        MessageDelegate next,
        CancellationToken cancellationToken)
    {
        var watch = System.Diagnostics.Stopwatch.StartNew();
        await next(context, cancellationToken);
        Console.WriteLine($"{context.Envelope.TypeName} took {watch.ElapsedMilliseconds} ms");
    }
}

var bus = new InMemoryBus(new InMemoryBusOptions
{
    Pipeline = new PipelineOptions
    {
        Additional = { new TimingMiddleware() }
    }
});
```

`next` is the rest of the pipeline. Always await it, and let exceptions propagate unless that middleware's job is to handle them. Catching an exception here and not rethrowing it will also skip the dead-letter step, because dead letter sits outside this middleware and only stores what was thrown through it.

## The in-memory bus

`InMemoryBus` invokes the subscribed handlers on the calling thread before `PublishAsync` or `SendAsync` returns. Nested messages run inline, in the same call, with the same correlation scope. There is no socket and no broker.

That is what you want for three cases.

**Unit tests.** A test can send a command and assert the events the handler published without starting DomeMQ. `Scenario` in `DomeEDA.Testing` is built on this: `Given` replays earlier events, `When` sends the command, and the result is ready when the call returns. A broker test has to wait for another thread to pop the message. The in-memory bus does not.

**A single process.** A small program, or the early stage of a larger one, can use the same handlers it will use later. `samples/OrderFlow` does this by default.

**Swapping the transport.** Handlers depend on `IEventBus` and `ICommandBus`, which both buses implement. The application chooses the implementation at startup. The handler classes stay put.

```csharp
using DomeEDA;
using DomeEDA.DomeMQ;
using DomeMQ.Client;

IEventBus events;
ICommandBus commands;

if (args.Contains("--domemq"))
{
    DomeMqBus domemq = await DomeMqBus.ConnectAsync(new DomeMqBusOptions
    {
        Client = new DomeMqClientOptions { Host = "127.0.0.1", Port = 5071 }
    });
    events = domemq;
    commands = domemq;
}
else
{
    var memory = new InMemoryBus();
    events = memory;
    commands = memory;
}

commands.Subscribe(new PlaceOrderHandler());
events.Subscribe(new OrderPlacedHandler());
await commands.SendAsync(new PlaceOrder("o-1001", "dome-mug", 2));
```

One difference matters. The in-memory `SendAsync` returns after the handlers have finished. `DomeMqBus.SendAsync` returns when the broker has accepted the bytes. The handler runs later, on the subscription that owns the queue. Tests of the in-memory bus can assert immediately. Tests of the DomeMQ bus wait until the handler signals that it ran.

## What DomeMQ changes

DomeMQ is a byte broker. A channel is owned by the connection that created it. Anyone may push. Only the owner may pop. There are no competing consumers on one channel.

DomeEDA uses that rule as follows.

A **command** has one handler, so it gets one queue, `eda.commands.{Type}`. The process that subscribes creates the queue and pops it. Senders only push, and the handler must subscribe before the first send or the channel does not exist yet.

An **event** can have many handlers, possibly in other processes. Each subscription gets its own queue, `eda.events.{Type}.{subscription}`. Publishing pushes one copy onto every known subscriber queue. That is fan-out. Two handlers do not race to take the same copy, and a slow billing handler does not block the warehouse handler's queue.

The trade-off is delivery. `Pop` removes the message before the handler runs. If the process stops after the pop and before the handler finishes, the message is gone. Retries and the dead-letter queue run after the pop, in the same process, so a handler exception can still be retried and then saved. They do not put the bytes back on the original channel. This is at-most-once delivery. The names, the ownership rules, and how a publisher in another process lists subscriber names are in [domemq.md](domemq.md).
