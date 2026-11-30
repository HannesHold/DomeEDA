namespace DomeEDA.Testing;

/// <summary>Thrown when a <see cref="ScenarioResult"/> assertion does not hold.</summary>
public sealed class ScenarioAssertionException : Exception
{
    public ScenarioAssertionException(string message)
        : base(message)
    {
    }
}

/// <summary>
/// Given prior events, when a command or event is handled, then assert what the handlers published.
/// The stimulus itself is not part of the result. Handlers run inline on <see cref="InMemoryBus"/>,
/// so <see cref="When(ICommand, CancellationToken)"/> returns after handling finishes.
/// Each scenario runs once.
/// </summary>
public sealed class Scenario
{
    private readonly InMemoryBus _bus;
    private readonly List<IEvent> _given = [];
    private bool _executed;

    private Scenario(InMemoryBus bus) => _bus = bus;

    public static Scenario For(InMemoryBus bus)
    {
        ArgumentNullException.ThrowIfNull(bus);
        return new Scenario(bus);
    }

    public Scenario Given(params IEvent[] events)
    {
        ArgumentNullException.ThrowIfNull(events);
        if (_executed)
        {
            throw new InvalidOperationException("Given must be called before When.");
        }

        foreach (IEvent message in events)
        {
            ArgumentNullException.ThrowIfNull(message);
            _given.Add(message);
        }

        return this;
    }

    public Task<ScenarioResult> When(ICommand command, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        return RunAsync((stimulus, token) => _bus.SendAsync(command, stimulus, token), cancellationToken);
    }

    public Task<ScenarioResult> When(IEvent message, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        return RunAsync((stimulus, token) => _bus.PublishAsync(message, stimulus, token), cancellationToken);
    }

    private async Task<ScenarioResult> RunAsync(
        Func<DeliveryOptions, CancellationToken, ValueTask> deliver,
        CancellationToken cancellationToken)
    {
        if (_executed)
        {
            throw new InvalidOperationException("The scenario has already been executed.");
        }

        _executed = true;
        foreach (IEvent given in _given)
        {
            await _bus.PublishAsync(given, cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        Guid stimulusId = Guid.NewGuid();
        int mark = _bus.Publications.Count;
        await deliver(new DeliveryOptions { MessageId = stimulusId }, cancellationToken).ConfigureAwait(false);
        var produced = new List<CapturedMessage>();
        foreach (CapturedMessage captured in _bus.Publications.Since(mark))
        {
            if (captured.Envelope.MessageId != stimulusId)
            {
                produced.Add(captured);
            }
        }

        return new ScenarioResult(produced);
    }
}

/// <summary>Messages produced while a <see cref="Scenario"/> handled its stimulus.</summary>
public sealed class ScenarioResult
{
    private readonly IReadOnlyList<CapturedMessage> _messages;

    internal ScenarioResult(IReadOnlyList<CapturedMessage> messages) => _messages = messages;

    public IReadOnlyList<CapturedMessage> Messages => _messages;

    public IReadOnlyList<CapturedMessage> Events => OfKind(MessageKind.Event);

    public IReadOnlyList<CapturedMessage> Commands => OfKind(MessageKind.Command);

    public ScenarioResult Published<TEvent>()
        where TEvent : IEvent
    {
        RequireAtLeastOne(MessageKind.Event, typeof(TEvent));
        return this;
    }

    public ScenarioResult Published<TEvent>(Action<TEvent> assert)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(assert);
        CapturedMessage message = RequireExactlyOne(MessageKind.Event, typeof(TEvent));
        assert((TEvent)message.Body);
        return this;
    }

    public ScenarioResult Sent<TCommand>()
        where TCommand : ICommand
    {
        RequireAtLeastOne(MessageKind.Command, typeof(TCommand));
        return this;
    }

    public ScenarioResult Sent<TCommand>(Action<TCommand> assert)
        where TCommand : ICommand
    {
        ArgumentNullException.ThrowIfNull(assert);
        CapturedMessage message = RequireExactlyOne(MessageKind.Command, typeof(TCommand));
        assert((TCommand)message.Body);
        return this;
    }

    public ScenarioResult PublishedNothing()
    {
        if (Events.Count != 0)
        {
            throw new ScenarioAssertionException("Expected no published events, but found " + Describe(Events) + ".");
        }

        return this;
    }

    public ScenarioResult SentNothing()
    {
        if (Commands.Count != 0)
        {
            throw new ScenarioAssertionException("Expected no sent commands, but found " + Describe(Commands) + ".");
        }

        return this;
    }

    public ScenarioResult PublishedInOrder(params Type[] types)
    {
        ArgumentNullException.ThrowIfNull(types);
        Type[] actual = Events.Select(static message => message.Body.GetType()).ToArray();
        if (!actual.SequenceEqual(types))
        {
            throw new ScenarioAssertionException(
                "Expected events [" + string.Join(", ", types.Select(static type => type.Name)) + "] but found ["
                + string.Join(", ", actual.Select(static type => type.Name)) + "].");
        }

        return this;
    }

    public MessageEnvelope EnvelopeOf<T>()
        where T : class
    {
        CapturedMessage message = RequireExactlyOne(typeof(T));
        return message.Envelope;
    }

    private void RequireAtLeastOne(MessageKind kind, Type type)
    {
        if (Count(kind, type) == 0)
        {
            throw new ScenarioAssertionException(
                $"Expected a {Label(kind)} of type {type.Name}, but none was produced. Actual: {Describe(_messages)}.");
        }
    }

    private CapturedMessage RequireExactlyOne(MessageKind kind, Type type)
    {
        CapturedMessage[] matches = Matching(kind, type);
        if (matches.Length != 1)
        {
            throw new ScenarioAssertionException(
                $"Expected exactly one {Label(kind)} of type {type.Name}, but found {matches.Length}. Actual: {Describe(_messages)}.");
        }

        return matches[0];
    }

    private CapturedMessage RequireExactlyOne(Type type)
    {
        CapturedMessage[] matches = _messages.Where(message => message.Body.GetType() == type).ToArray();
        if (matches.Length != 1)
        {
            throw new ScenarioAssertionException(
                $"Expected exactly one message of type {type.Name}, but found {matches.Length}. Actual: {Describe(_messages)}.");
        }

        return matches[0];
    }

    private int Count(MessageKind kind, Type type) => Matching(kind, type).Length;

    private CapturedMessage[] Matching(MessageKind kind, Type type) =>
        OfKind(kind).Where(message => message.Body.GetType() == type).ToArray();

    private IReadOnlyList<CapturedMessage> OfKind(MessageKind kind)
    {
        var list = new List<CapturedMessage>();
        foreach (CapturedMessage message in _messages)
        {
            if (message.Envelope.Kind == kind)
            {
                list.Add(message);
            }
        }

        return list;
    }

    private static string Label(MessageKind kind) => kind == MessageKind.Command ? "command" : "event";

    private static string Describe(IReadOnlyList<CapturedMessage> messages)
    {
        if (messages.Count == 0)
        {
            return "(none)";
        }

        return string.Join(", ", messages.Select(static message => message.Body.GetType().Name));
    }
}
