namespace DomeEDA;

/// <summary>Options for <see cref="InMemoryBus"/>.</summary>
public sealed class InMemoryBusOptions
{
    public IClock Clock { get; init; } = SystemClock.Instance;

    public IEventSerializer Serializer { get; init; } = new JsonEventSerializer();

    public PipelineOptions Pipeline { get; init; } = new();

    /// <summary>When null, the bus creates its own registry.</summary>
    public HandlerRegistry? Handlers { get; init; }
}

/// <summary>
/// Bus that invokes handlers on the calling thread before <c>PublishAsync</c> or <c>SendAsync</c> returns.
/// Nested publishes run inline and inherit correlation and causation from <see cref="MessageScope"/>.
/// </summary>
public sealed class InMemoryBus : IEventBus, ICommandBus, IAsyncDisposable
{
    private readonly MessageFactory _factory;
    private readonly HandlerInvoker _invoker;
    private readonly HandlerRegistry _handlers;
    private readonly PublicationLog _publications = new();
    private int _disposed;

    public InMemoryBus()
        : this(new InMemoryBusOptions())
    {
    }

    public InMemoryBus(InMemoryBusOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Clock);
        ArgumentNullException.ThrowIfNull(options.Serializer);
        ArgumentNullException.ThrowIfNull(options.Pipeline);
        Options = options;
        _handlers = options.Handlers ?? new HandlerRegistry();
        _factory = new MessageFactory(options.Clock, options.Serializer);
        _invoker = new HandlerInvoker(_handlers, BuildPipeline(options.Pipeline), this, this);
    }

    public InMemoryBusOptions Options { get; }

    public HandlerRegistry Handlers => _handlers;

    /// <summary>Every event and command accepted by this bus, including the stimulus a scenario later hides.</summary>
    public PublicationLog Publications => _publications;

    public ValueTask PublishAsync<TEvent>(
        TEvent message,
        DeliveryOptions? options = null,
        CancellationToken cancellationToken = default)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(message);
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();
        return DeliverAsync(message, MessageKind.Event, options, cancellationToken);
    }

    public ValueTask SendAsync<TCommand>(
        TCommand message,
        DeliveryOptions? options = null,
        CancellationToken cancellationToken = default)
        where TCommand : ICommand
    {
        ArgumentNullException.ThrowIfNull(message);
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();
        Type commandType = message.GetType();
        if (!_handlers.HasCommandHandler(commandType))
        {
            throw new HandlerNotFoundException(commandType);
        }

        return DeliverAsync(message, MessageKind.Command, options, cancellationToken);
    }

    public IDisposable Subscribe<TEvent>(IEventHandler<TEvent> handler)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(handler);
        ThrowIfDisposed();
        Options.Serializer.Register(typeof(TEvent));
        return _handlers.Register(handler);
    }

    public IDisposable Subscribe<TEvent>(Func<IEventHandler<TEvent>> factory)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(factory);
        ThrowIfDisposed();
        Options.Serializer.Register(typeof(TEvent));
        return _handlers.Register(factory);
    }

    public IDisposable Subscribe<TCommand>(ICommandHandler<TCommand> handler)
        where TCommand : ICommand
    {
        ArgumentNullException.ThrowIfNull(handler);
        ThrowIfDisposed();
        Options.Serializer.Register(typeof(TCommand));
        return _handlers.Register(handler);
    }

    public IDisposable Subscribe<TCommand>(Func<ICommandHandler<TCommand>> factory)
        where TCommand : ICommand
    {
        ArgumentNullException.ThrowIfNull(factory);
        ThrowIfDisposed();
        Options.Serializer.Register(typeof(TCommand));
        return _handlers.Register(factory);
    }

    public ValueTask DisposeAsync()
    {
        Interlocked.Exchange(ref _disposed, 1);
        return ValueTask.CompletedTask;
    }

    private async ValueTask DeliverAsync(object message, MessageKind kind, DeliveryOptions? options, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();
        MessageEnvelope envelope = _factory.Create(message, kind, options);
        _publications.Record(new CapturedMessage(envelope, message));
        await _invoker.InvokeAsync(envelope, message, cancellationToken).ConfigureAwait(false);
    }

    private void ThrowIfDisposed()
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            throw new ObjectDisposedException(nameof(InMemoryBus));
        }
    }

    internal static MessagePipeline BuildPipeline(PipelineOptions options)
    {
        var middleware = new List<IMessageMiddleware>();
        if (options.DeadLetter is not null)
        {
            middleware.Add(new DeadLetterMiddleware(options.DeadLetter, options.SwallowAfterDeadLetter));
        }

        middleware.Add(new LoggingMiddleware(options.Logger));
        if (options.Retry.MaxAttempts > 1)
        {
            middleware.Add(new RetryMiddleware(options.Retry, options.Logger));
        }

        middleware.AddRange(options.Additional);
        return new MessagePipeline(middleware);
    }
}
