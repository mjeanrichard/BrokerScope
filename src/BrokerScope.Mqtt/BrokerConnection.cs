using System.Buffers;
using System.Net;
using System.Text;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Memory;
using BrokerScope.Core.Messages;
using MQTTnet;
using MQTTnet.Formatter;
using MQTTnet.Packets;
using MQTTnet.Protocol;

namespace BrokerScope.Mqtt;

public enum MqttVersion
{
    V311,
    V500,
}

public sealed class BrokerConnectionOptions
{
    public required string Host { get; init; }

    public int Port { get; init; } = 1883;

    public MqttVersion ProtocolVersion { get; init; } = MqttVersion.V500;

    public string? ClientId { get; init; }

    public string? Username { get; init; }

    public string? Password { get; init; }

    public bool UseTls { get; init; }

    /// <summary>Accept untrusted / self-signed server certificates (UI must warn).</summary>
    public bool AllowUntrustedCertificates { get; init; }

    public TimeSpan KeepAlive { get; init; } = TimeSpan.FromSeconds(30);

    public bool CleanSession { get; init; } = true;
}

/// <summary>
/// Thin MQTTnet client wrapper: connects, manages subscriptions and copies
/// received messages into the connection's <see cref="IngestProducer"/>.
/// </summary>
public sealed class BrokerConnection : IAsyncDisposable
{
    private const int ReadBufferBytes = 64 * 1024;

    private readonly IMqttClient _client;
    private readonly BrokerConnectionOptions _options;
    private readonly ReusableBufferWriter _properties = new(256);
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly HashSet<string> _subscriptions = new(StringComparer.Ordinal);
    private volatile bool _disconnecting;

    public BrokerConnection(IngestProducer producer, BrokerConnectionOptions options)
    {
        ArgumentNullException.ThrowIfNull(producer);
        ArgumentNullException.ThrowIfNull(options);
        Producer = producer;
        _options = options;
        _client = new MqttClientFactory().CreateMqttClient();
        _client.ApplicationMessageReceivedAsync += OnMessageReceived;
        _client.DisconnectedAsync += OnDisconnected;
    }

    /// <summary>
    /// Raised on an MQTT client thread when an established connection ends,
    /// with the reason; <c>null</c> when <see cref="DisconnectAsync"/> was called.
    /// </summary>
    public event Action<string?>? Disconnected;

    public IngestProducer Producer { get; }

    public bool IsConnected => _client.IsConnected;

    public async Task ConnectAsync(CancellationToken cancellationToken = default)
    {
        MqttClientOptionsBuilder builder = new MqttClientOptionsBuilder()
            .WithTcpServer(_options.Host, _options.Port)
            .WithProtocolVersion(_options.ProtocolVersion == MqttVersion.V500 ? MqttProtocolVersion.V500 : MqttProtocolVersion.V311)
            .WithKeepAlivePeriod(_options.KeepAlive)
            .WithCleanSession(_options.CleanSession);

        if (!_options.UseTls)
        {
            // TLS (SslStream) already reads whole records; plain TCP needs read buffering.
            builder.WithStreamProvider(new BufferedTcpStreamProvider(ReadBufferBytes));
        }

        if (!string.IsNullOrEmpty(_options.ClientId))
        {
            builder.WithClientId(_options.ClientId);
        }

        if (_options.Username is not null)
        {
            builder.WithCredentials(_options.Username, _options.Password);
        }

        if (_options.UseTls)
        {
            builder.WithTlsOptions(tls =>
            {
                tls.UseTls();
                if (_options.AllowUntrustedCertificates)
                {
                    tls.WithCertificateValidationHandler(_ => true);
                }
            });
        }

        MqttClientConnectResult result = await _client.ConnectAsync(builder.Build(), cancellationToken).ConfigureAwait(false);
        if (result.ResultCode != MqttClientConnectResultCode.Success)
        {
            throw new InvalidOperationException($"Connect failed: {result.ResultCode} {result.ReasonString}");
        }
    }

    /// <summary>Subscribes to the given filters (QoS 2 = receive at the publisher's QoS).</summary>
    public async Task SubscribeAsync(IEnumerable<string> filters, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(filters);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            List<string> added = filters.Where(f => !_subscriptions.Contains(f)).Distinct(StringComparer.Ordinal).ToList();
            if (added.Count == 0)
            {
                return;
            }

            // Update matching first so no message for a new filter is missed by recordings.
            Producer.Subscriptions = Producer.Subscriptions.With([.. _subscriptions, .. added]);
            MqttClientSubscribeOptionsBuilder builder = new MqttClientSubscribeOptionsBuilder();
            foreach (string? filter in added)
            {
                builder.WithTopicFilter(filter, MqttQualityOfServiceLevel.ExactlyOnce);
            }

            await _client.SubscribeAsync(builder.Build(), cancellationToken).ConfigureAwait(false);
            _subscriptions.UnionWith(added);
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task UnsubscribeAsync(IEnumerable<string> filters, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(filters);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            List<string> removed = filters.Where(_subscriptions.Contains).Distinct(StringComparer.Ordinal).ToList();
            if (removed.Count == 0)
            {
                return;
            }

            MqttClientUnsubscribeOptionsBuilder builder = new MqttClientUnsubscribeOptionsBuilder();
            foreach (string? filter in removed)
            {
                builder.WithTopicFilter(filter);
            }

            await _client.UnsubscribeAsync(builder.Build(), cancellationToken).ConfigureAwait(false);
            _subscriptions.ExceptWith(removed);
            Producer.Subscriptions = Producer.Subscriptions.With(_subscriptions);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Publishes on this connection's client. Independent of the ingest pipeline,
    /// so it never blocks receiving or recording.
    /// </summary>
    public async Task PublishAsync(PublishRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        MqttApplicationMessageBuilder builder = new MqttApplicationMessageBuilder()
            .WithTopic(request.Topic)
            .WithPayload(new ReadOnlySequence<byte>(request.Payload))
            .WithQualityOfServiceLevel((MqttQualityOfServiceLevel)request.Qos)
            .WithRetainFlag(request.Retain);

        if (_options.ProtocolVersion == MqttVersion.V500)
        {
            if (!string.IsNullOrEmpty(request.ContentType))
            {
                builder.WithContentType(request.ContentType);
            }

            if (!string.IsNullOrEmpty(request.ResponseTopic))
            {
                builder.WithResponseTopic(request.ResponseTopic);
            }

            if (request.CorrelationData is { Length: > 0 })
            {
                builder.WithCorrelationData(request.CorrelationData);
            }

            if (request.MessageExpiryInterval != 0)
            {
                builder.WithMessageExpiryInterval(request.MessageExpiryInterval);
            }

            if (request.PayloadIsUtf8)
            {
                builder.WithPayloadFormatIndicator(MqttPayloadFormatIndicator.CharacterData);
            }

            foreach (KeyValuePair<string, string> property in request.UserProperties)
            {
                builder.WithUserProperty(property.Key, Encoding.UTF8.GetBytes(property.Value));
            }
        }

        MqttClientPublishResult result = await _client.PublishAsync(builder.Build(), cancellationToken).ConfigureAwait(false);
        if (!result.IsSuccess)
        {
            throw new InvalidOperationException($"Publish failed: {result.ReasonCode} {result.ReasonString}".TrimEnd());
        }
    }

    public async Task DisconnectAsync(CancellationToken cancellationToken = default)
    {
        if (_client.IsConnected)
        {
            _disconnecting = true;
            await _client.DisconnectAsync(new MqttClientDisconnectOptions(), cancellationToken).ConfigureAwait(false);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await DisconnectAsync().ConfigureAwait(false);
        _client.Dispose();
        _gate.Dispose();
    }

    private Task OnDisconnected(MqttClientDisconnectedEventArgs e)
    {
        if (e.ClientWasConnected)
        {
            string? reason = null;
            if (!_disconnecting)
            {
                reason = !string.IsNullOrEmpty(e.ReasonString) ? e.ReasonString : e.Exception?.Message ?? e.Reason.ToString();
            }

            Disconnected?.Invoke(reason);
        }

        return Task.CompletedTask;
    }

    private Task OnMessageReceived(MqttApplicationMessageReceivedEventArgs e)
    {
        MqttApplicationMessage message = e.ApplicationMessage;
        _properties.Clear();
        EncodeProperties(message, _properties);
        Producer.TryWrite(
            message.Topic,
            (byte)message.QualityOfServiceLevel,
            message.Retain,
            _properties.WrittenSpan,
            message.Payload);
        return Task.CompletedTask;
    }

    internal static void EncodeProperties(MqttApplicationMessage message, ReusableBufferWriter output)
    {
        MessagePropertyWriter writer = new MessagePropertyWriter(output);
        writer.WriteString(MessagePropertyKind.ContentType, message.ContentType);
        writer.WriteString(MessagePropertyKind.ResponseTopic, message.ResponseTopic);
        if (message.CorrelationData is { Length: > 0 } correlation)
        {
            writer.WriteBytes(MessagePropertyKind.CorrelationData, correlation);
        }

        if (message.MessageExpiryInterval != 0)
        {
            writer.WriteUInt32(MessagePropertyKind.MessageExpiryInterval, message.MessageExpiryInterval);
        }

        if (message.PayloadFormatIndicator != MqttPayloadFormatIndicator.Unspecified)
        {
            writer.WriteByte(MessagePropertyKind.PayloadFormatIndicator, (byte)message.PayloadFormatIndicator);
        }

        if (message.UserProperties is { Count: > 0 } userProperties)
        {
            foreach (MqttUserProperty? property in userProperties)
            {
                writer.WriteUserProperty(property.Name, property.ValueBuffer.Span);
            }
        }

        if (message.SubscriptionIdentifiers is { Count: > 0 } ids)
        {
            foreach (uint id in ids)
            {
                writer.WriteUInt32(MessagePropertyKind.SubscriptionIdentifier, id);
            }
        }
    }
}
