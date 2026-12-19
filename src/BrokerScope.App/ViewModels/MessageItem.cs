using System.Text;
using BrokerScope.App.Formatting;
using BrokerScope.Core.Messages;

namespace BrokerScope.App.ViewModels;

/// <summary>An MQTT 5 user property of a message.</summary>
public sealed record UserProperty(string Name, string Value)
{
    public string Text => $"{Name}: {Value}";
}

/// <summary>A message copied out of the in-memory window.</summary>
public sealed class MessageItem
{
    private const int PreviewBytes = 256;

    public MessageItem(long sequence, long timestampTicks, byte qos, bool retain, byte[] payload, ReadOnlySpan<byte> properties, string? topicLabel = null)
    {
        ArgumentNullException.ThrowIfNull(payload);
        UserProperties = ReadUserProperties(properties);
        Sequence = sequence;
        TimestampTicks = timestampTicks;
        Qos = qos;
        Retain = retain;
        Payload = payload;
        TopicLabel = topicLabel;
        TimeText = Format.Time(timestampTicks, milliseconds: true);
        Flags = retain ? $"QoS {qos}  R" : $"QoS {qos}";
        Preview = Format.Preview(payload.AsSpan(0, Math.Min(payload.Length, PreviewBytes)), payload.Length > PreviewBytes);
    }

    public long Sequence { get; }

    public long TimestampTicks { get; }

    public byte Qos { get; }

    public bool Retain { get; }

    public byte[] Payload { get; }

    /// <summary>Topic relative to the selected node's parent; null when listing a single topic.</summary>
    public string? TopicLabel { get; }

    public string TimeText { get; }

    public string Flags { get; }

    public string Preview { get; }

    public IReadOnlyList<UserProperty> UserProperties { get; }

    public bool HasUserProperties => UserProperties.Count > 0;

    private static UserProperty[] ReadUserProperties(ReadOnlySpan<byte> blob)
    {
        if (blob.IsEmpty)
        {
            return [];
        }

        List<UserProperty> list = [];
        MessagePropertyReader reader = new MessagePropertyReader(blob);
        while (reader.MoveNext())
        {
            if (reader.Kind == MessagePropertyKind.UserProperty)
            {
                list.Add(new UserProperty(Encoding.UTF8.GetString(reader.Name), Encoding.UTF8.GetString(reader.Value)));
            }
        }

        return [.. list];
    }
}
