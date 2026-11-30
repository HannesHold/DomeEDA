using System.Globalization;
using DomeMQ;
using DomeMQ.Client;

namespace DomeEDA.DomeMQ;

/// <summary>
/// Event and command bus over a DomeMQ broker.
/// Commands are one <see cref="ChannelKind.Queue"/> owned by the single handler.
/// Each event subscription is its own queue, because only the connection that created a channel can pop it.
/// Publishers push one copy onto every subscriber queue. Pops remove the message before the handler runs,
/// so delivery is at most once: a crash after pop and before the handler finishes drops the message.
/// </summary>
public sealed class DomeMqBus : IEventBus, ICommandBus, IAsyncDisposable
{
    public const string ContentType = "application/vnd.domeeda+json";

    private readonly DomeMqBusOptions _options;
    private readonly DomeMqClient _publisher;
    private readonly DomeMqClient? _deadLetterOwner;
    private readonly string? _deadLetterChannel;
    private readonly MessageFactory _factory;
    private readonly HandlerRegistry _handlers = new();
    private readonly HandlerInvoker _invoker;
    private readonly PublicationLog _publications;
    private readonly PushOptions _push = new() { ContentType = ContentType };
    private readonly CancellationTokenSource _stop = new();
    private readonly object _mapGate = new();
    private readonly object _lifetimeGate = new();
    private readonly Dictionary<Type, HashSet<string>> _localEvents = [];
    private readonly List<Task> _loops = [];
    private readonly List<DomeMqClient> _clients = [];
    private int _consumerSerial;
    private int _disposed;

    private DomeMqBus(DomeMqBusOptions options, DomeMqClient publisher, DomeMqClient? deadLetterOwner, string? deadLetterChannel)
    {
        _options = options;
        _publisher = publisher;
        _deadLetterOwner = deadLetterOwner;
        _deadLetterChannel = deadLetterChannel;
        _publications = options.PublicationLog ?? new PublicationLog();
        _factory = new MessageFactory(options.Clock, options.Serializer);
        _invoker = new HandlerInvoker(_handlers, BuildPipeline(options, publisher, deadLetterChannel), this, this);
        Track(publisher);
        if (deadLetterOwner is not null)
        {
            Track(deadLetterOwner);
        }
    }

    /// <summary>Messages this bus successfully pushed, or accepted locally when an event had no subscribers.</summary>
    public PublicationLog Publications => _publications;

    public HandlerRegistry Handlers => _handlers;

    public static async Task<DomeMqBus> ConnectAsync(DomeMqBusOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Client);
        ArgumentNullException.ThrowIfNull(options.Serializer);
        ArgumentNullException.ThrowIfNull(options.Clock);
        ArgumentNullException.ThrowIfNull(options.Pipeline);
        ArgumentNullException.ThrowIfNull(options.Channels);
        DomeMqClient publisher = await DomeMqClient.ConnectAsync(CopyClient(options.Client, "publisher"), cancellationToken).ConfigureAwait(false);
        DomeMqClient? deadOwner = null;
        string? deadChannel = null;
        try
        {
            if (options.UseDeadLetterChannel && options.Pipeline.DeadLetter is null)
            {
                deadChannel = options.Channels.DeadLetterChannel();
                deadOwner = await DomeMqClient.ConnectAsync(CopyClient(options.Client, "dead-letter"), cancellationToken).ConfigureAwait(false);
                try
                {
                    await deadOwner.CreateChannelAsync(deadChannel, ChannelKind.Queue, cancellationToken: cancellationToken).ConfigureAwait(false);
                }
                catch (DomeMqException exception) when (exception.Code == ErrorCode.ChannelExists)
                {
                    await deadOwner.DisposeAsync().ConfigureAwait(false);
                    deadOwner = null;
                }
            }

            return new DomeMqBus(options, publisher, deadOwner, deadChannel);
        }
        catch
        {
            await publisher.DisposeAsync().ConfigureAwait(false);
            if (deadOwner is not null)
            {
                await deadOwner.DisposeAsync().ConfigureAwait(false);
            }

            throw;
        }
    }

    public ValueTask PublishAsync<TEvent>(
        TEvent message,
        DeliveryOptions? options = null,
        CancellationToken cancellationToken = default)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(message);
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();
        return PublishCoreAsync(message, options, cancellationToken);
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
        return SendCoreAsync(message, options, cancellationToken);
    }

    public IDisposable Subscribe<TEvent>(IEventHandler<TEvent> handler)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(handler);
        return Subscribe(SubscriptionNames.FromHandler(handler), handler);
    }

    public IDisposable Subscribe<TEvent>(Func<IEventHandler<TEvent>> factory)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(factory);
        return Subscribe(typeof(TEvent).Name, factory);
    }

    /// <summary>
    /// Owns the queue <c>eda.events.{type}.{subscription}</c> and pops it until the subscription is disposed.
    /// The same name must be listed on publishers in other processes via <see cref="DomeMqBusOptions.RemoteEventSubscribers"/>.
    /// </summary>
    public IDisposable Subscribe<TEvent>(string subscription, IEventHandler<TEvent> handler)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(handler);
        return Subscribe(subscription, () => handler);
    }

    public IDisposable Subscribe<TEvent>(string subscription, Func<IEventHandler<TEvent>> factory)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(factory);
        ThrowIfDisposed();
        string name = SubscriptionNames.Require(subscription);
        string channel = _options.Channels.EventChannel(typeof(TEvent), name);
        AddLocal(typeof(TEvent), name);
        IDisposable? registration = null;
        ConsumerLease lease;
        try
        {
            _options.Serializer.Register(typeof(TEvent));
            registration = _handlers.Register(factory);
            lease = StartConsumer(ClientName("evt-" + name), channel);
        }
        catch
        {
            registration?.Dispose();
            RemoveLocal(typeof(TEvent), name);
            throw;
        }

        return new ActionSubscription(() =>
        {
            RemoveLocal(typeof(TEvent), name);
            registration.Dispose();
            lease.ReleaseAsync().AsTask().GetAwaiter().GetResult();
        });
    }

    public IDisposable Subscribe<TCommand>(ICommandHandler<TCommand> handler)
        where TCommand : ICommand
    {
        ArgumentNullException.ThrowIfNull(handler);
        return Subscribe(() => handler);
    }

    public IDisposable Subscribe<TCommand>(Func<ICommandHandler<TCommand>> factory)
        where TCommand : ICommand
    {
        ArgumentNullException.ThrowIfNull(factory);
        ThrowIfDisposed();
        string channel = _options.Channels.CommandChannel(typeof(TCommand));
        _options.Serializer.Register(typeof(TCommand));
        IDisposable registration = _handlers.Register(factory);
        ConsumerLease lease;
        try
        {
            lease = StartConsumer(ClientName("cmd-" + typeof(TCommand).Name), channel);
        }
        catch
        {
            registration.Dispose();
            throw;
        }

        return new ActionSubscription(() =>
        {
            registration.Dispose();
            lease.ReleaseAsync().AsTask().GetAwaiter().GetResult();
        });
    }

    /// <summary>Pops currently queued dead letters. Only the bus that owns the dead-letter channel can drain it.</summary>
    public async Task<IReadOnlyList<DeadLetterMessage>> DrainDeadLettersAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        if (_deadLetterOwner is null || _deadLetterChannel is null)
        {
            throw new DomeEdaException("This bus does not own the dead-letter channel. The first connected bus that enables it owns the queue.");
        }

        IReadOnlyList<DomeMqMessage> batch = await _deadLetterOwner.PopAsync(
            _deadLetterChannel,
            new PopOptions { MaxMessages = 32, Timeout = TimeSpan.Zero },
            cancellationToken).ConfigureAwait(false);
        var letters = new List<DeadLetterMessage>(batch.Count);
        foreach (DomeMqMessage message in batch)
        {
            SerializedEnvelope decoded = _options.Serializer.DeserializeEnvelope(message.Body);
            decoded.Envelope.Headers.TryGetValue(MessageHeaders.DeadLetterError, out string? error);
            decoded.Envelope.Headers.TryGetValue(MessageHeaders.DeadLetterErrorType, out string? errorType);
            decoded.Envelope.Headers.TryGetValue(MessageHeaders.DeadLetterAttempts, out string? attemptsText);
            int attempts = 1;
            if (attemptsText is not null)
            {
                _ = int.TryParse(attemptsText, NumberStyles.Integer, CultureInfo.InvariantCulture, out attempts);
            }

            letters.Add(new DeadLetterMessage
            {
                Envelope = decoded.Envelope,
                Error = error ?? "",
                ErrorType = errorType ?? "",
                Attempts = attempts
            });
        }

        return letters;
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _stop.Cancel();
        Task[] loops;
        DomeMqClient[] clients;
        lock (_lifetimeGate)
        {
            loops = _loops.ToArray();
            clients = _clients.ToArray();
            _clients.Clear();
        }

        foreach (Task loop in loops)
        {
            try
            {
                await loop.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        foreach (DomeMqClient client in clients)
        {
            try
            {
                await client.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        _stop.Dispose();
    }

    private async ValueTask PublishCoreAsync<TEvent>(TEvent message, DeliveryOptions? options, CancellationToken cancellationToken)
        where TEvent : IEvent
    {
        MessageEnvelope envelope = _factory.Create(message, MessageKind.Event, options);
        byte[] bytes = _options.Serializer.SerializeEnvelope(envelope);
        Type eventType = message.GetType();
        List<string> targets = Targets(eventType);
        if (targets.Count == 0)
        {
            Log(EdaLogLevel.Information, "Publish", $"No subscribers for {envelope.TypeName}. The event was not pushed.");
            _publications.Record(new CapturedMessage(envelope, message!));
            return;
        }

        List<Exception>? errors = null;
        foreach (string name in targets)
        {
            string channel = _options.Channels.EventChannel(eventType, name);
            try
            {
                await _publisher.PushAsync(channel, bytes, _push, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                errors ??= [];
                errors.Add(new DomeEdaException(
                    $"Failed to push {envelope.TypeName} to subscription '{name}' on channel '{channel}'. The subscriber must own that queue before publishers push.",
                    exception));
            }
        }

        if (errors is { Count: 1 })
        {
            throw errors[0];
        }

        if (errors is { Count: > 1 })
        {
            throw new AggregateException("Failed to push the event to one or more subscribers.", errors);
        }

        _publications.Record(new CapturedMessage(envelope, message!));
    }

    private async ValueTask SendCoreAsync<TCommand>(TCommand message, DeliveryOptions? options, CancellationToken cancellationToken)
        where TCommand : ICommand
    {
        MessageEnvelope envelope = _factory.Create(message, MessageKind.Command, options);
        byte[] bytes = _options.Serializer.SerializeEnvelope(envelope);
        string channel = _options.Channels.CommandChannel(message.GetType());
        try
        {
            await _publisher.PushAsync(channel, bytes, _push, cancellationToken).ConfigureAwait(false);
        }
        catch (DomeMqException exception) when (exception.Code == ErrorCode.ChannelNotFound)
        {
            throw new DomeEdaException(
                $"Command channel '{channel}' does not exist. The process that handles {typeof(TCommand).Name} must subscribe before commands are sent.",
                exception);
        }

        _publications.Record(new CapturedMessage(envelope, message!));
    }

    private ConsumerLease StartConsumer(string clientName, string channel)
    {
        return StartConsumerAsync(clientName, channel).GetAwaiter().GetResult();
    }

    private async Task<ConsumerLease> StartConsumerAsync(string clientName, string channel)
    {
        DomeMqClient client = await DomeMqClient.ConnectAsync(CopyClient(_options.Client, clientName), CancellationToken.None).ConfigureAwait(false);
        try
        {
            await client.CreateChannelAsync(channel, ChannelKind.Queue, cancellationToken: CancellationToken.None).ConfigureAwait(false);
        }
        catch (DomeMqException exception) when (exception.Code == ErrorCode.ChannelExists)
        {
            await client.DisposeAsync().ConfigureAwait(false);
            throw new DomeEdaException(
                $"Channel '{channel}' already exists and is owned by another connection. Only the owner can pop, so each command type and each event subscription needs its own channel.",
                exception);
        }
        catch
        {
            await client.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        var subscriptionStop = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        Task loop = Task.Run(() => ConsumeAsync(client, channel, subscriptionStop.Token), CancellationToken.None);
        lock (_lifetimeGate)
        {
            _clients.Add(client);
            _loops.Add(loop);
        }

        return new ConsumerLease(client, loop, subscriptionStop, DisposeClientOnceAsync);
    }

    private async Task ConsumeAsync(DomeMqClient client, string channel, CancellationToken cancellationToken)
    {
        var pop = new PopOptions
        {
            MaxMessages = Math.Clamp(_options.PopBatchSize, 1, 1024),
            Timeout = _options.PopTimeout
        };
        while (!cancellationToken.IsCancellationRequested)
        {
            IReadOnlyList<DomeMqMessage> batch;
            try
            {
                batch = await client.PopAsync(channel, pop, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is OperationCanceledException || cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                Log(EdaLogLevel.Error, "Consume", $"Pop failed on '{channel}'.", exception);
                try
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                continue;
            }

            foreach (DomeMqMessage message in batch)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                try
                {
                    await DispatchAsync(message.Body, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception exception)
                {
                    Log(EdaLogLevel.Error, "Consume", $"Dispatch failed on '{channel}'.", exception);
                }
            }
        }
    }

    private async ValueTask DispatchAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        SerializedEnvelope decoded;
        try
        {
            decoded = _options.Serializer.DeserializeEnvelope(body.Span);
        }
        catch (Exception exception)
        {
            Log(EdaLogLevel.Error, "Deserialize", "Dropped a payload that is not a DomeEDA envelope.", exception);
            return;
        }

        await _invoker.InvokeAsync(decoded.Envelope, decoded.Body, cancellationToken).ConfigureAwait(false);
    }

    private List<string> Targets(Type type)
    {
        var names = new SortedSet<string>(StringComparer.Ordinal);
        lock (_mapGate)
        {
            if (_localEvents.TryGetValue(type, out HashSet<string>? local))
            {
                foreach (string name in local)
                {
                    names.Add(name);
                }
            }
        }

        if (_options.RemoteEventSubscribers.TryGetValue(type, out IReadOnlyCollection<string>? remote))
        {
            foreach (string name in remote)
            {
                names.Add(SubscriptionNames.Require(name));
            }
        }

        return names.ToList();
    }

    private void AddLocal(Type type, string name)
    {
        lock (_mapGate)
        {
            if (!_localEvents.TryGetValue(type, out HashSet<string>? set))
            {
                set = new HashSet<string>(StringComparer.Ordinal);
                _localEvents.Add(type, set);
            }

            if (!set.Add(name))
            {
                throw new DuplicateHandlerException($"Subscription '{name}' is already registered for '{type.FullName}'.");
            }
        }
    }

    private void RemoveLocal(Type type, string name)
    {
        lock (_mapGate)
        {
            if (_localEvents.TryGetValue(type, out HashSet<string>? set))
            {
                set.Remove(name);
            }
        }
    }

    private void Track(DomeMqClient client)
    {
        lock (_lifetimeGate)
        {
            _clients.Add(client);
        }
    }

    private async ValueTask DisposeClientOnceAsync(DomeMqClient client)
    {
        bool remove;
        lock (_lifetimeGate)
        {
            remove = _clients.Remove(client);
        }

        if (!remove)
        {
            return;
        }

        try
        {
            await client.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
        }
    }

    private string ClientName(string role)
    {
        int serial = Interlocked.Increment(ref _consumerSerial);
        string name = role + "-" + serial.ToString(CultureInfo.InvariantCulture);
        return name.Length <= 180 ? name : name[..180];
    }

    private void Log(EdaLogLevel level, string category, string message, Exception? exception = null)
    {
        _options.Pipeline.Logger.Log(level, category, message, exception);
    }

    private void ThrowIfDisposed()
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            throw new ObjectDisposedException(nameof(DomeMqBus));
        }
    }

    private static MessagePipeline BuildPipeline(DomeMqBusOptions options, DomeMqClient publisher, string? deadLetterChannel)
    {
        PipelineOptions pipeline = options.Pipeline;
        IDeadLetterSink? sink = pipeline.DeadLetter;
        bool swallow = pipeline.SwallowAfterDeadLetter;
        if (sink is null && deadLetterChannel is not null)
        {
            sink = new DomeMqDeadLetterSink(
                publisher,
                options.Serializer,
                deadLetterChannel,
                new PushOptions { ContentType = ContentType });
            swallow = true;
        }

        var middleware = new List<IMessageMiddleware>();
        if (sink is not null)
        {
            middleware.Add(new DeadLetterMiddleware(sink, swallow));
        }

        middleware.Add(new LoggingMiddleware(pipeline.Logger));
        if (pipeline.Retry.MaxAttempts > 1)
        {
            middleware.Add(new RetryMiddleware(pipeline.Retry, pipeline.Logger));
        }

        middleware.AddRange(pipeline.Additional);
        return new MessagePipeline(middleware);
    }

    private static DomeMqClientOptions CopyClient(DomeMqClientOptions source, string role)
    {
        return new DomeMqClientOptions
        {
            Transport = source.Transport,
            Host = source.Host,
            Port = source.Port,
            Path = source.Path,
            ClientName = "domeeda-" + role,
            AuthToken = source.AuthToken,
            MaxPayloadSize = source.MaxPayloadSize,
            RequestTimeout = source.RequestTimeout,
            PopTimeout = source.PopTimeout,
            HeartbeatInterval = source.HeartbeatInterval,
            ReadTimeout = source.ReadTimeout,
            WriteTimeout = source.WriteTimeout,
            Tls = source.Tls,
            TrafficObserver = source.TrafficObserver
        };
    }

    private sealed class ConsumerLease
    {
        private readonly DomeMqClient _client;
        private readonly Task _loop;
        private readonly CancellationTokenSource _stop;
        private readonly Func<DomeMqClient, ValueTask> _disposeClient;
        private int _released;

        public ConsumerLease(DomeMqClient client, Task loop, CancellationTokenSource stop, Func<DomeMqClient, ValueTask> disposeClient)
        {
            _client = client;
            _loop = loop;
            _stop = stop;
            _disposeClient = disposeClient;
        }

        public async ValueTask ReleaseAsync()
        {
            if (Interlocked.Exchange(ref _released, 1) != 0)
            {
                return;
            }

            _stop.Cancel();
            try
            {
                await _loop.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
            }
            catch (Exception)
            {
            }

            await _disposeClient(_client).ConfigureAwait(false);
            _stop.Dispose();
        }
    }

    private sealed class ActionSubscription : IDisposable
    {
        private readonly Action _dispose;
        private int _disposed;

        public ActionSubscription(Action dispose) => _dispose = dispose;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                _dispose();
            }
        }
    }
}
