using BrokerScope.Core.Messages;
using BrokerScope.Core.Topics;

namespace BrokerScope.Core.Recording;

/// <summary>A message handed to recording sinks. Spans are only valid during the call.</summary>
public readonly ref struct RecordedMessage
{
    public RecordedMessage(
        int connectionIndex,
        string connectionName,
        string topic,
        int topicId,
        long timestampTicks,
        byte qos,
        bool retain,
        ReadOnlySpan<byte> properties,
        ReadOnlySpan<byte> payload,
        ulong subscriptionMask,
        SubscriptionSet subscriptions,
        PayloadKind payloadKind)
    {
        PayloadKind = payloadKind;
        ConnectionIndex = connectionIndex;
        ConnectionName = connectionName;
        Topic = topic;
        TopicId = topicId;
        TimestampTicks = timestampTicks;
        Qos = qos;
        Retain = retain;
        Properties = properties;
        Payload = payload;
        SubscriptionMask = subscriptionMask;
        Subscriptions = subscriptions;
    }

    public int ConnectionIndex { get; }

    public string ConnectionName { get; }

    public string Topic { get; }

    /// <summary>Tree node id of the topic (unique across connections).</summary>
    public int TopicId { get; }

    /// <summary>UTC receive time in ticks.</summary>
    public long TimestampTicks { get; }

    public byte Qos { get; }

    public bool Retain { get; }

    public ReadOnlySpan<byte> Properties { get; }

    public ReadOnlySpan<byte> Payload { get; }

    /// <summary>Bit per <see cref="Subscriptions"/> slot whose filter matches the topic.</summary>
    public ulong SubscriptionMask { get; }

    public SubscriptionSet Subscriptions { get; }

    /// <summary>Payload classification (computed once, in parallel, by the pipeline).</summary>
    public PayloadKind PayloadKind { get; }
}

/// <summary>
/// Receives processed messages on the pipeline thread. Implementations must not
/// throw; I/O failures are reported via their own status.
/// </summary>
public interface IRecordingSink
{
    void Write(in RecordedMessage message);

    /// <summary>Called after each processed batch (e.g. to flush buffers).</summary>
    void EndBatch();

    /// <summary>Flushes and closes all files. Called once, on the pipeline thread.</summary>
    void Complete();
}
