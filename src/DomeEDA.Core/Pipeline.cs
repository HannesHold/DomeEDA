namespace DomeEDA;

/// <summary>The next step in a handler pipeline.</summary>
public delegate ValueTask MessageDelegate(DispatchContext context, CancellationToken cancellationToken);

/// <summary>One message about to be handled, plus the attempt counter retries update.</summary>
public sealed class DispatchContext
{
    public required MessageEnvelope Envelope { get; init; }

    public required object Message { get; init; }

    public required IMessageContext MessageContext { get; init; }

    public required Func<CancellationToken, ValueTask> InvokeHandlerAsync { get; init; }

    /// <summary>1 for the first attempt. <see cref="RetryMiddleware"/> increments this before each later attempt.</summary>
    public int Attempt { get; set; } = 1;
}

/// <summary>Composable step around handler invocation.</summary>
public interface IMessageMiddleware
{
    ValueTask InvokeAsync(DispatchContext context, MessageDelegate next, CancellationToken cancellationToken);
}

/// <summary>Runs middleware from the outside in, then the handler delegate.</summary>
public sealed class MessagePipeline
{
    private readonly IReadOnlyList<IMessageMiddleware> _middleware;

    public MessagePipeline(IReadOnlyList<IMessageMiddleware> middleware)
    {
        ArgumentNullException.ThrowIfNull(middleware);
        _middleware = middleware.ToArray();
    }

    public ValueTask InvokeAsync(DispatchContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        MessageDelegate next = static (item, token) => item.InvokeHandlerAsync(token);
        for (int index = _middleware.Count - 1; index >= 0; index--)
        {
            IMessageMiddleware middleware = _middleware[index];
            MessageDelegate inner = next;
            next = (item, token) => middleware.InvokeAsync(item, inner, token);
        }

        return next(context, cancellationToken);
    }
}

/// <summary>
/// Settings for the default pipeline. Order is dead-letter, logging, retry, then <see cref="Additional"/>.
/// The handler itself always runs inside a <see cref="MessageScope"/> so outgoing messages inherit causation.
/// </summary>
public sealed class PipelineOptions
{
    public IEdaLogger Logger { get; set; } = NullEdaLogger.Instance;

    public RetryPolicy Retry { get; set; } = RetryPolicy.None;

    public IDeadLetterSink? DeadLetter { get; set; }

    /// <summary>When true, a failure is recorded and then treated as handled.</summary>
    public bool SwallowAfterDeadLetter { get; set; }

    /// <summary>Middleware inserted after retry and immediately before the handler.</summary>
    public List<IMessageMiddleware> Additional { get; } = [];
}

/// <summary>Writes one line before handling and one line for the outcome.</summary>
public sealed class LoggingMiddleware : IMessageMiddleware
{
    private readonly IEdaLogger _logger;

    public LoggingMiddleware(IEdaLogger logger)
    {
        ArgumentNullException.ThrowIfNull(logger);
        _logger = logger;
    }

    public async ValueTask InvokeAsync(DispatchContext context, MessageDelegate next, CancellationToken cancellationToken)
    {
        MessageEnvelope envelope = context.Envelope;
        _logger.Log(EdaLogLevel.Information, "Handle", $"Handling {Kind(envelope)} {envelope.TypeName} {envelope.MessageId:D}.");
        try
        {
            await next(context, cancellationToken).ConfigureAwait(false);
            _logger.Log(EdaLogLevel.Debug, "Handle", $"Handled {envelope.TypeName} {envelope.MessageId:D}.");
        }
        catch (Exception exception)
        {
            _logger.Log(EdaLogLevel.Error, "Handle", $"Failed {envelope.TypeName} {envelope.MessageId:D}.", exception);
            throw;
        }
    }

    private static string Kind(MessageEnvelope envelope) =>
        envelope.Kind == MessageKind.Command ? "command" : "event";
}

/// <summary>How many times a handler may run, and how long to wait between failures.</summary>
public sealed class RetryPolicy
{
    /// <summary>Total attempts, including the first. Values below 1 are treated as 1.</summary>
    public int MaxAttempts { get; init; } = 1;

    public TimeSpan Delay { get; init; } = TimeSpan.Zero;

    /// <summary>Multiplies <see cref="Delay"/> after each failure. 1 keeps the delay fixed. 2 doubles it.</summary>
    public double Multiplier { get; init; } = 1;

    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>When set, only exceptions for which this returns true are retried.</summary>
    public Func<Exception, bool>? ShouldRetry { get; init; }

    public static RetryPolicy None { get; } = new();

    public static RetryPolicy Fixed(int maxAttempts, TimeSpan delay) => new()
    {
        MaxAttempts = maxAttempts,
        Delay = delay,
        Multiplier = 1
    };

    public TimeSpan DelayForAttempt(int failedAttempt)
    {
        if (Delay <= TimeSpan.Zero || failedAttempt < 1)
        {
            return TimeSpan.Zero;
        }

        double factor = Multiplier <= 0 ? 1 : Math.Pow(Multiplier, failedAttempt - 1);
        double milliseconds = Delay.TotalMilliseconds * factor;
        if (milliseconds > MaxDelay.TotalMilliseconds)
        {
            milliseconds = MaxDelay.TotalMilliseconds;
        }

        if (milliseconds < 0)
        {
            return TimeSpan.Zero;
        }

        return TimeSpan.FromMilliseconds(milliseconds);
    }
}

/// <summary>Runs the rest of the pipeline again after a failure until <see cref="RetryPolicy.MaxAttempts"/> is exhausted.</summary>
public sealed class RetryMiddleware : IMessageMiddleware
{
    private readonly RetryPolicy _policy;
    private readonly IEdaLogger _logger;

    public RetryMiddleware(RetryPolicy policy, IEdaLogger logger)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentNullException.ThrowIfNull(logger);
        _policy = policy;
        _logger = logger;
    }

    public async ValueTask InvokeAsync(DispatchContext context, MessageDelegate next, CancellationToken cancellationToken)
    {
        int maxAttempts = Math.Max(1, _policy.MaxAttempts);
        int attempt = 0;
        while (true)
        {
            attempt++;
            context.Attempt = attempt;
            try
            {
                await next(context, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (Exception exception) when (CanRetry(exception, attempt, maxAttempts))
            {
                TimeSpan delay = _policy.DelayForAttempt(attempt);
                _logger.Log(
                    EdaLogLevel.Warning,
                    "Retry",
                    $"Attempt {attempt} of {maxAttempts} failed for {context.Envelope.TypeName}; retrying in {delay}.",
                    exception);
                if (delay > TimeSpan.Zero)
                {
                    await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    private bool CanRetry(Exception exception, int attempt, int maxAttempts)
    {
        if (exception is OperationCanceledException || attempt >= maxAttempts)
        {
            return false;
        }

        return _policy.ShouldRetry is null || _policy.ShouldRetry(exception);
    }
}

/// <summary>A handler failed after every retry.</summary>
public sealed class DeadLetter
{
    public DeadLetter(MessageEnvelope envelope, object? message, Exception error, int attempts)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(error);
        Envelope = envelope;
        Message = message;
        Error = error;
        Attempts = attempts;
    }

    public MessageEnvelope Envelope { get; }

    public object? Message { get; }

    public Exception Error { get; }

    public int Attempts { get; }
}

/// <summary>Receives messages whose handlers failed on the final attempt.</summary>
public interface IDeadLetterSink
{
    ValueTask WriteAsync(DeadLetter letter, CancellationToken cancellationToken);
}

/// <summary>Stores dead letters in memory.</summary>
public sealed class InMemoryDeadLetterSink : IDeadLetterSink
{
    private readonly List<DeadLetter> _items = [];
    private readonly object _gate = new();

    public IReadOnlyList<DeadLetter> Items
    {
        get
        {
            lock (_gate)
            {
                return _items.ToArray();
            }
        }
    }

    public ValueTask WriteAsync(DeadLetter letter, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(letter);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _items.Add(letter);
        }

        return ValueTask.CompletedTask;
    }
}

/// <summary>Records the final handler failure. Retries sit inside this middleware, so only the last failure is stored.</summary>
public sealed class DeadLetterMiddleware : IMessageMiddleware
{
    private readonly IDeadLetterSink _sink;
    private readonly bool _swallow;

    public DeadLetterMiddleware(IDeadLetterSink sink, bool swallow)
    {
        ArgumentNullException.ThrowIfNull(sink);
        _sink = sink;
        _swallow = swallow;
    }

    public async ValueTask InvokeAsync(DispatchContext context, MessageDelegate next, CancellationToken cancellationToken)
    {
        try
        {
            await next(context, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            await _sink.WriteAsync(new DeadLetter(context.Envelope, context.Message, exception, context.Attempt), cancellationToken).ConfigureAwait(false);
            if (!_swallow)
            {
                throw;
            }
        }
    }
}
