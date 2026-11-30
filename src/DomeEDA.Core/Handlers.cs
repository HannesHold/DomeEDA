namespace DomeEDA;

/// <summary>Non-generic event handler used by the dispatcher. Implement <see cref="IEventHandler{TEvent}"/>.</summary>
public interface IEventHandler
{
    ValueTask HandleAsync(object message, IMessageContext context, CancellationToken cancellationToken);
}

/// <summary>Non-generic command handler used by the dispatcher. Implement <see cref="ICommandHandler{TCommand}"/>.</summary>
public interface ICommandHandler
{
    ValueTask HandleAsync(object message, IMessageContext context, CancellationToken cancellationToken);
}

/// <summary>Handles one event type. Many handlers may be registered for the same event.</summary>
public interface IEventHandler<in TEvent> : IEventHandler
    where TEvent : IEvent
{
    ValueTask HandleAsync(TEvent message, IMessageContext context, CancellationToken cancellationToken);

    ValueTask IEventHandler.HandleAsync(object message, IMessageContext context, CancellationToken cancellationToken) =>
        HandleAsync((TEvent)message, context, cancellationToken);
}

/// <summary>Handles one command type. Exactly one handler may be registered for each command.</summary>
public interface ICommandHandler<in TCommand> : ICommandHandler
    where TCommand : ICommand
{
    ValueTask HandleAsync(TCommand message, IMessageContext context, CancellationToken cancellationToken);

    ValueTask ICommandHandler.HandleAsync(object message, IMessageContext context, CancellationToken cancellationToken) =>
        HandleAsync((TCommand)message, context, cancellationToken);
}

/// <summary>
/// Base class for an event handler. The name avoids clashing with <see cref="System.EventHandler{TEventArgs}"/>.
/// </summary>
public abstract class EventHandlerBase<TEvent> : IEventHandler<TEvent>
    where TEvent : IEvent
{
    public abstract ValueTask HandleAsync(TEvent message, IMessageContext context, CancellationToken cancellationToken);
}

/// <summary>Base class for a command handler.</summary>
public abstract class CommandHandler<TCommand> : ICommandHandler<TCommand>
    where TCommand : ICommand
{
    public abstract ValueTask HandleAsync(TCommand message, IMessageContext context, CancellationToken cancellationToken);
}

/// <summary>Adapts a delegate to <see cref="IEventHandler{TEvent}"/>.</summary>
public sealed class DelegateEventHandler<TEvent> : IEventHandler<TEvent>
    where TEvent : IEvent
{
    private readonly Func<TEvent, IMessageContext, CancellationToken, ValueTask> _handle;

    public DelegateEventHandler(Func<TEvent, IMessageContext, CancellationToken, ValueTask> handle)
    {
        ArgumentNullException.ThrowIfNull(handle);
        _handle = handle;
    }

    public DelegateEventHandler(Action<TEvent, IMessageContext> handle)
        : this(Adapt(handle))
    {
    }

    private static Func<TEvent, IMessageContext, CancellationToken, ValueTask> Adapt(Action<TEvent, IMessageContext> handle)
    {
        ArgumentNullException.ThrowIfNull(handle);
        return (message, context, _) =>
        {
            handle(message, context);
            return ValueTask.CompletedTask;
        };
    }

    public ValueTask HandleAsync(TEvent message, IMessageContext context, CancellationToken cancellationToken) =>
        _handle(message, context, cancellationToken);
}

/// <summary>Adapts a delegate to <see cref="ICommandHandler{TCommand}"/>.</summary>
public sealed class DelegateCommandHandler<TCommand> : ICommandHandler<TCommand>
    where TCommand : ICommand
{
    private readonly Func<TCommand, IMessageContext, CancellationToken, ValueTask> _handle;

    public DelegateCommandHandler(Func<TCommand, IMessageContext, CancellationToken, ValueTask> handle)
    {
        ArgumentNullException.ThrowIfNull(handle);
        _handle = handle;
    }

    public DelegateCommandHandler(Action<TCommand, IMessageContext> handle)
        : this(Adapt(handle))
    {
    }

    private static Func<TCommand, IMessageContext, CancellationToken, ValueTask> Adapt(Action<TCommand, IMessageContext> handle)
    {
        ArgumentNullException.ThrowIfNull(handle);
        return (message, context, _) =>
        {
            handle(message, context);
            return ValueTask.CompletedTask;
        };
    }

    public ValueTask HandleAsync(TCommand message, IMessageContext context, CancellationToken cancellationToken) =>
        _handle(message, context, cancellationToken);
}
