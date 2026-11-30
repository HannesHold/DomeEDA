using System.Text;

namespace DomeEDA.DomeMQ;

/// <summary>
/// Maps events and commands onto DomeMQ channel names.
/// Commands use one queue per command type. Events use one queue per subscriber.
/// Names are limited to 256 bytes, which is DomeMQ's channel-name cap.
/// </summary>
public sealed class DomeMqChannelNames
{
    public const int MaxBytes = 256;

    public Func<Type, string> Command { get; init; } = static type =>
        "eda.commands." + MessageTypeName.ChannelSegment(type);

    public Func<Type, string, string> Event { get; init; } = static (type, subscription) =>
        "eda.events." + MessageTypeName.ChannelSegment(type) + "." + subscription;

    public string DeadLetter { get; init; } = "eda.dead-letter";

    public string CommandChannel(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return Validate(Command(type));
    }

    public string EventChannel(Type type, string subscription)
    {
        ArgumentNullException.ThrowIfNull(type);
        ArgumentException.ThrowIfNullOrWhiteSpace(subscription);
        return Validate(Event(type, subscription));
    }

    public string DeadLetterChannel() => Validate(DeadLetter);

    public static string Validate(string name)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            throw new DomeEdaException("A DomeMQ channel name is required.");
        }

        if (Encoding.UTF8.GetByteCount(name) > MaxBytes)
        {
            throw new DomeEdaException($"DomeMQ channel name '{name}' is longer than {MaxBytes} bytes.");
        }

        return name;
    }
}

internal static class SubscriptionNames
{
    public static string Require(string name)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            throw new ArgumentException("Subscription name is required.", nameof(name));
        }

        foreach (char character in name)
        {
            if (char.IsAsciiLetterOrDigit(character) || character is '.' or '_' or '-')
            {
                continue;
            }

            throw new ArgumentException(
                $"Subscription name '{name}' may contain only letters, digits, '.', '_', and '-'.",
                nameof(name));
        }

        return name;
    }

    public static string FromHandler(object handler)
    {
        string name = handler.GetType().Name;
        int tick = name.IndexOf('`', StringComparison.Ordinal);
        if (tick > 0)
        {
            name = name[..tick];
        }

        return Require(name);
    }
}
