namespace DomeEDA;

/// <summary>
/// Explicit handler registration. There is no dependency-injection container.
/// Event types keep every registration. Command types keep exactly one.
/// A factory delegate is called once per delivery.
/// </summary>
public sealed class HandlerRegistry
{
    private readonly object _gate = new();
    private readonly Dictionary<Type, List<Registration>> _events = [];
    private readonly Dictionary<Type, Registration> _commands = [];

    public IDisposable Register<TEvent>(IEventHandler<TEvent> handler)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(handler);
        return Register(() => handler);
    }

    public IDisposable Register<TEvent>(Func<IEventHandler<TEvent>> factory)
        where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(factory);
        var registration = new Registration(() =>
        {
            IEventHandler<TEvent> created = factory() ?? throw new DomeEdaException($"Event handler factory for {typeof(TEvent).FullName} returned null.");
            return created;
        });
        lock (_gate)
        {
            if (!_events.TryGetValue(typeof(TEvent), out List<Registration>? list))
            {
                list = [];
                _events.Add(typeof(TEvent), list);
            }

            list.Add(registration);
        }

        return new Subscription(() =>
        {
            lock (_gate)
            {
                if (_events.TryGetValue(typeof(TEvent), out List<Registration>? list))
                {
                    list.Remove(registration);
                }
            }
        });
    }

    public IDisposable Register<TCommand>(ICommandHandler<TCommand> handler)
        where TCommand : ICommand
    {
        ArgumentNullException.ThrowIfNull(handler);
        return Register(() => handler);
    }

    public IDisposable Register<TCommand>(Func<ICommandHandler<TCommand>> factory)
        where TCommand : ICommand
    {
        ArgumentNullException.ThrowIfNull(factory);
        var registration = new Registration(() =>
        {
            ICommandHandler<TCommand> created = factory() ?? throw new DomeEdaException($"Command handler factory for {typeof(TCommand).FullName} returned null.");
            return created;
        });
        lock (_gate)
        {
            if (_commands.ContainsKey(typeof(TCommand)))
            {
                throw new DuplicateHandlerException($"A command handler for '{typeof(TCommand).FullName}' is already registered. Commands have exactly one handler.");
            }

            _commands.Add(typeof(TCommand), registration);
        }

        return new Subscription(() =>
        {
            lock (_gate)
            {
                if (_commands.TryGetValue(typeof(TCommand), out Registration? current) && ReferenceEquals(current, registration))
                {
                    _commands.Remove(typeof(TCommand));
                }
            }
        });
    }

    public bool HasCommandHandler(Type commandType)
    {
        ArgumentNullException.ThrowIfNull(commandType);
        lock (_gate)
        {
            return _commands.ContainsKey(commandType);
        }
    }

    public int EventHandlerCount(Type eventType)
    {
        ArgumentNullException.ThrowIfNull(eventType);
        lock (_gate)
        {
            return _events.TryGetValue(eventType, out List<Registration>? list) ? list.Count : 0;
        }
    }

    internal Func<ICommandHandler>? FindCommand(Type commandType)
    {
        lock (_gate)
        {
            if (!_commands.TryGetValue(commandType, out Registration? registration))
            {
                return null;
            }

            return () => (ICommandHandler)registration.Factory();
        }
    }

    internal IReadOnlyList<Func<IEventHandler>> CopyEvents(Type eventType)
    {
        lock (_gate)
        {
            if (!_events.TryGetValue(eventType, out List<Registration>? list) || list.Count == 0)
            {
                return [];
            }

            var factories = new Func<IEventHandler>[list.Count];
            for (int index = 0; index < list.Count; index++)
            {
                Func<object> factory = list[index].Factory;
                factories[index] = () => (IEventHandler)factory();
            }

            return factories;
        }
    }

    private sealed class Registration(Func<object> factory)
    {
        public Func<object> Factory { get; } = factory;
    }

    private sealed class Subscription(Action dispose) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                dispose();
            }
        }
    }
}
