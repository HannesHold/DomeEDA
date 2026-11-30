using System.Runtime.ExceptionServices;

namespace DomeEDA;

/// <summary>Runs registered handlers through a <see cref="MessagePipeline"/> and a correlation scope.</summary>
public sealed class HandlerInvoker
{
    private readonly HandlerRegistry _handlers;
    private readonly MessagePipeline _pipeline;
    private readonly IEventBus _events;
    private readonly ICommandBus _commands;

    public HandlerInvoker(HandlerRegistry handlers, MessagePipeline pipeline, IEventBus events, ICommandBus commands)
    {
        ArgumentNullException.ThrowIfNull(handlers);
        ArgumentNullException.ThrowIfNull(pipeline);
        ArgumentNullException.ThrowIfNull(events);
        ArgumentNullException.ThrowIfNull(commands);
        _handlers = handlers;
        _pipeline = pipeline;
        _events = events;
        _commands = commands;
    }

    public async ValueTask InvokeAsync(MessageEnvelope envelope, object message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(message);
        Type type = message.GetType();
        if (envelope.Kind == MessageKind.Command)
        {
            Func<ICommandHandler>? factory = _handlers.FindCommand(type);
            if (factory is null)
            {
                throw new HandlerNotFoundException(type);
            }

            await InvokeOneAsync(envelope, message, () => factory(), cancellationToken).ConfigureAwait(false);
            return;
        }

        IReadOnlyList<Func<IEventHandler>> factories = _handlers.CopyEvents(type);
        List<Exception>? errors = null;
        foreach (Func<IEventHandler> factory in factories)
        {
            try
            {
                await InvokeOneAsync(envelope, message, () => factory(), cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                errors ??= [];
                errors.Add(exception);
            }
        }

        if (errors is null)
        {
            return;
        }

        if (errors.Count == 1)
        {
            ExceptionDispatchInfo.Capture(errors[0]).Throw();
        }

        throw new AggregateException($"One or more handlers failed for event '{type.FullName}'.", errors);
    }

    private async ValueTask InvokeOneAsync(
        MessageEnvelope envelope,
        object message,
        Func<object> factory,
        CancellationToken cancellationToken)
    {
        object handler = factory() ?? throw new DomeEdaException($"Handler factory for {message.GetType().FullName} returned null.");
        var context = new MessageContext(envelope, _events, _commands, cancellationToken);
        var dispatch = new DispatchContext
        {
            Envelope = envelope,
            Message = message,
            MessageContext = context,
            InvokeHandlerAsync = token =>
            {
                using IDisposable scope = MessageScope.Push(context);
                return InvokeHandler(handler, message, context, token);
            }
        };
        await _pipeline.InvokeAsync(dispatch, cancellationToken).ConfigureAwait(false);
    }

    private static ValueTask InvokeHandler(object handler, object message, IMessageContext context, CancellationToken cancellationToken)
    {
        if (handler is ICommandHandler commandHandler && message is ICommand)
        {
            return commandHandler.HandleAsync(message, context, cancellationToken);
        }

        if (handler is IEventHandler eventHandler)
        {
            return eventHandler.HandleAsync(message, context, cancellationToken);
        }

        throw new DomeEdaException($"Handler {handler.GetType().FullName} does not implement a DomeEDA handler interface.");
    }
}
