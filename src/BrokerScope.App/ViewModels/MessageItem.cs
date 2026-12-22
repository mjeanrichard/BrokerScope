using System.Globalization;
using System.Text;
using BrokerScope.App.Formatting;
using BrokerScope.Core.Messages;

namespace BrokerScope.App.ViewModels;

/// <summary>An MQTT 5 property of a message (standard or user), already formatted for display.</summary>
public sealed record MessageProperty(string Name, string Value, bool IsUser = false)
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
        Properties = ReadProperties(properties);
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

    public IReadOnlyList<MessageProperty> Properties { get; }

    /// <summary>Standard MQTT 5 properties, shown as badges.</summary>
    public IReadOnlyList<MessageProperty> StandardProperties => field ??= [.. Properties.Where(p => !p.IsUser)];

    /// <summary>User properties, shown as a table.</summary>
    public IReadOnlyList<MessageProperty> UserProperties => field ??= [.. Properties.Where(p => p.IsUser)];

    /// <summary>Header of the collapsible user properties table.</summary>
    public string UserPropertiesHeader => $"USER PROPERTIES ({UserProperties.Count})";

    public bool HasStandardProperties => Properties.Any(p => !p.IsUser);

    public bool HasUserProperties => Properties.Any(p => p.IsUser);

    private static MessageProperty[] ReadProperties(ReadOnlySpan<byte> blob)
    {
        if (blob.IsEmpty)
        {
            return [];
        }

        List<MessageProperty> list = [];
        MessagePropertyReader reader = new MessagePropertyReader(blob);
        while (reader.MoveNext())
        {
            switch (reader.Kind)
            {
                case MessagePropertyKind.ContentType:
                    list.Add(new MessageProperty("Content type", Encoding.UTF8.GetString(reader.Value)));
                    break;
                case MessagePropertyKind.ResponseTopic:
                    list.Add(new MessageProperty("Response topic", Encoding.UTF8.GetString(reader.Value)));
                    break;
                case MessagePropertyKind.CorrelationData:
                    list.Add(new MessageProperty("Correlation data", FormatBytes(reader.Value)));
                    break;
                case MessagePropertyKind.MessageExpiryInterval:
                    list.Add(new MessageProperty("Expiry", $"{reader.UInt32Value} s"));
                    break;
                case MessagePropertyKind.PayloadFormatIndicator:
                    list.Add(new MessageProperty("Payload format", reader.UInt32Value == 1 ? "UTF-8" : "unspecified"));
                    break;
                case MessagePropertyKind.SubscriptionIdentifier:
                    list.Add(new MessageProperty("Subscription id", reader.UInt32Value.ToString(CultureInfo.InvariantCulture)));
                    break;
                case MessagePropertyKind.UserProperty:
                    list.Add(new MessageProperty(Encoding.UTF8.GetString(reader.Name), Encoding.UTF8.GetString(reader.Value), true));
                    break;
            }
        }

        return [.. list];
    }

    /// <summary>UTF-8 text when valid and printable, otherwise hex.</summary>
    private static string FormatBytes(ReadOnlySpan<byte> value)
    {
        try
        {
            string text = new UTF8Encoding(false, true).GetString(value);
            if (!text.Any(char.IsControl))
            {
                return text;
            }
        }
        catch (DecoderFallbackException)
        {
        }

        return Convert.ToHexString(value);
    }
}
