# Pipeline

Why these steps exist, and how to add your own, is in [introduction.md](introduction.md). This page is the reference for order and settings.

Each handler invocation runs through a `MessagePipeline`. Middleware is a `IMessageMiddleware`:

```csharp
public interface IMessageMiddleware
{
    ValueTask InvokeAsync(DispatchContext context, MessageDelegate next, CancellationToken cancellationToken);
}
```

The default order, from the outside in:

1. `DeadLetterMiddleware`, when a sink is configured.
2. `LoggingMiddleware`.
3. `RetryMiddleware`, when `RetryPolicy.MaxAttempts` is greater than 1.
4. `PipelineOptions.Additional`, in list order.
5. The handler, inside a `MessageScope`.

Correlation is not optional middleware. The invoker pushes `MessageScope` around the handler, including every retry, so a nested publish during attempt 2 still points at the same incoming message.

Build a custom pipeline with `new MessagePipeline(middleware)` and pass it by composing `PipelineOptions`, or construct `MessagePipeline` yourself and call it through `HandlerInvoker` from another transport.

## Logging

A log line per message is how you connect a failure to the correlation id and find the rest of the flow. The core stays free of a logging package, so the hook is small. `IEdaLogger` is that hook. It has a level, a category, a message, and an optional exception. The core does not reference `Microsoft.Extensions.Logging`. `NullEdaLogger` discards every call. `RecordingLogger` in the testing package keeps them.

`LoggingMiddleware` writes an information line before the rest of the pipeline and a debug line on success. A failure is logged at error and rethrown, so the dead-letter middleware outside it still sees the exception.

## Retry

Retry is for a failure that will probably pass on its own, such as a database that refuses connections for a moment. A permanent error should not be attempted forever. `RetryPolicy.None` runs the handler once. `RetryPolicy.Fixed(attempts, delay)` retries until `attempts` total runs have been used. `Multiplier` scales the delay after each failure. `MaxDelay` caps it. `ShouldRetry` filters exception types. `OperationCanceledException` is never retried.

The factory is not called again between attempts. `DispatchContext.Attempt` is 1 on the first run.

A delay of zero is the right setting for tests. The delay uses `Task.Delay` and honors the caller's `CancellationToken`.

## Dead letter

After the last attempt, the message and the exception have to be kept somewhere. Otherwise the work is gone and you cannot see why it failed or send it again. When the inner pipeline throws something other than `OperationCanceledException`, `DeadLetterMiddleware` writes a `DeadLetter` to `IDeadLetterSink`: the envelope, the message object, the exception, and the attempt count. Retries sit inside this middleware, so only the final failure is stored.

`SwallowAfterDeadLetter` controls what happens next.

- `false` (in-memory default when you set a sink): the exception is written, then rethrown to the caller.
- `true`: the exception is written and the invocation completes. Remaining work is not told that this handler failed.

`InMemoryDeadLetterSink` keeps the letters in a list.

On `DomeMqBus`, when `UseDeadLetterChannel` is true and no sink was supplied, the bus pushes the enriched envelope to `eda.dead-letter` and swallows the failure so the consumer loop keeps going. Headers `domeeda-error`, `domeeda-error-type`, and `domeeda-attempts` record the failure. The first connected bus owns that queue and can `DrainDeadLettersAsync`. A later bus still pushes to the same channel.

Event handlers are isolated. One handler's failure does not skip the others. A single failure is rethrown as itself. More than one failure is thrown as `AggregateException` after every handler has run. Each handler has already passed through its own pipeline, so each can be dead-lettered on its own.

## Cancellation

The token passed to `PublishAsync` or `SendAsync` is the token on `IMessageContext` and the token given to the handler. Cancelling it stops a retry delay and, if the handler observes the token, the handler itself. Cancellation is not a dead letter.
