namespace BrokerScope.Mqtt;

/// <summary>One message to publish. MQTT 5 fields are ignored on 3.1.1 connections.</summary>
public sealed class PublishRequest
{
    public required string Topic { get; init; }

    public ReadOnlyMemory<byte> Payload { get; init; }

    /// <summary>0, 1 or 2.</summary>
    public byte Qos { get; init; }

    public bool Retain { get; init; }

    public string? ContentType { get; init; }

    public string? ResponseTopic { get; init; }

    public byte[]? CorrelationData { get; init; }

    /// <summary>Seconds; 0 = no expiry.</summary>
    public uint MessageExpiryInterval { get; init; }

    public bool PayloadIsUtf8 { get; init; }

    public IReadOnlyList<KeyValuePair<string, string>> UserProperties { get; init; } = [];
}
