namespace DomeEDA;

/// <summary>Publishes events and registers their handlers.</summary>
public interface IEventBus
{
    ValueTask PublishAsync<TEvent>(
        TEvent message,
        DeliveryOptions? options = null,
        CancellationToken cancellationToken = default)
        where TEvent : IEvent;

    /// <summary>Registers a handler. Every registered handler runs, in registration order.</summary>
    IDisposable Subscribe<TEvent>(IEventHandler<TEvent> handler)
        where TEvent : IEvent;

    /// <summary>Registers a factory called once per delivery, not once per retry.</summary>
    IDisposable Subscribe<TEvent>(Func<IEventHandler<TEvent>> factory)
        where TEvent : IEvent;
}

/// <summary>Sends commands and registers the single handler for each command type.</summary>
public interface ICommandBus
{
    ValueTask SendAsync<TCommand>(
        TCommand message,
        DeliveryOptions? options = null,
        CancellationToken cancellationToken = default)
        where TCommand : ICommand;

    /// <summary>Registers the only handler for this command. A second registration throws.</summary>
    IDisposable Subscribe<TCommand>(ICommandHandler<TCommand> handler)
        where TCommand : ICommand;

    /// <summary>Registers a factory called once per delivery, not once per retry.</summary>
    IDisposable Subscribe<TCommand>(Func<ICommandHandler<TCommand>> factory)
        where TCommand : ICommand;
}
