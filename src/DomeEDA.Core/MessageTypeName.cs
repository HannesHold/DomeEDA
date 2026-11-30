using System.Text;

namespace DomeEDA;

/// <summary>Stable type names stored on envelopes and used in default DomeMQ channel names.</summary>
public static class MessageTypeName
{
    /// <summary>Returns <c>Namespace.Type, Assembly</c> without version, culture, or public key token.</summary>
    public static string Of(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        string fullName = type.FullName ?? type.Name;
        string? assembly = type.Assembly.GetName().Name;
        return assembly is null ? fullName : fullName + ", " + assembly;
    }

    /// <summary>
    /// Returns a channel-safe segment: letters, digits, <c>.</c>, <c>_</c>, and <c>-</c>.
    /// Other characters, including generic arity markers, become <c>_</c>.
    /// </summary>
    public static string ChannelSegment(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        string fullName = (type.FullName ?? type.Name).Replace('+', '.');
        var builder = new StringBuilder(fullName.Length);
        foreach (char character in fullName)
        {
            if (char.IsAsciiLetterOrDigit(character) || character is '.' or '_' or '-')
            {
                builder.Append(character);
            }
            else
            {
                builder.Append('_');
            }
        }

        return builder.ToString();
    }
}
