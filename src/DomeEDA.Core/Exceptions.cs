namespace DomeEDA;

/// <summary>Base exception for DomeEDA failures.</summary>
public class DomeEdaException : Exception
{
    public DomeEdaException(string message)
        : base(message)
    {
    }

    public DomeEdaException(string message, Exception inner)
        : base(message, inner)
    {
    }
}

/// <summary>A command was sent and no handler is registered for it.</summary>
public sealed class HandlerNotFoundException : DomeEdaException
{
    public HandlerNotFoundException(Type messageType)
        : base($"No handler is registered for command '{messageType.FullName}'. Commands have exactly one handler.")
    {
        MessageType = messageType;
    }

    public Type MessageType { get; }
}

/// <summary>A second command handler, or a second DomeMQ subscription name, was registered.</summary>
public sealed class DuplicateHandlerException : DomeEdaException
{
    public DuplicateHandlerException(string message)
        : base(message)
    {
    }
}

/// <summary>A message body or envelope could not be serialized or deserialized.</summary>
public sealed class SerializationException : DomeEdaException
{
    public SerializationException(string message)
        : base(message)
    {
    }

    public SerializationException(string message, Exception inner)
        : base(message, inner)
    {
    }
}
