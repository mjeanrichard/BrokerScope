using BrokerScope.App.Formatting;

namespace BrokerScope.App.ViewModels;

/// <summary>A message copied out of the in-memory window.</summary>
public sealed class MessageItem
{
    private const int PreviewBytes = 256;

    public MessageItem(long sequence, long timestampTicks, byte qos, bool retain, byte[] payload, string? topicLabel = null)
    {
        ArgumentNullException.ThrowIfNull(payload);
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
}
