using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Memory;
using BrokerScope.Core.Messages;
using BrokerScope.Core.Tree;
using BrokerScope.Core.Window;
using MQTTnet;
using MQTTnet.Formatter;
using MQTTnet.Protocol;
using MQTTnet.Server;

namespace BrokerScope.Mqtt.Tests;

public sealed class BrokerConnectionTests : IAsyncLifetime
{
    private readonly int _port = FreePort();
    private readonly int _tlsPort = FreePort();
    private MqttServer _server = null!;

    public async Task InitializeAsync()
    {
        MqttServerFactory factory = new MqttServerFactory();
        MqttServerOptions options = factory.CreateServerOptionsBuilder()
            .WithDefaultEndpoint()
            .WithDefaultEndpointPort(_port)
            .WithEncryptedEndpoint()
            .WithEncryptedEndpointPort(_tlsPort)
            .WithEncryptionCertificate(CreateSelfSignedCertificate())
            .Build();
        _server = factory.CreateMqttServer(options);
        _server.ValidatingConnectionAsync += e =>
        {
            if (e.UserName is not null && (e.UserName != "user" || e.Password != "secret"))
            {
                e.ReasonCode = MqttConnectReasonCode.BadUserNameOrPassword;
            }

            return Task.CompletedTask;
        };
        await _server.StartAsync();
    }

    public async Task DisposeAsync()
    {
        await _server.StopAsync();
        _server.Dispose();
    }

    [Theory]
    [InlineData(MqttVersion.V500)]
    [InlineData(MqttVersion.V311)]
    public async Task Receives_messages_into_the_pipeline(MqttVersion version)
    {
        using IngestPipeline pipeline = new IngestPipeline();
        IngestProducer producer = pipeline.AddConnection("local");
        await using BrokerConnection connection = new BrokerConnection(producer, new BrokerConnectionOptions
        {
            Host = "127.0.0.1",
            Port = _port,
            ProtocolVersion = version,
            ClientId = "monitor-" + version,
        });
        await connection.ConnectAsync();
        Assert.True(connection.IsConnected);
        Assert.Same(producer, connection.Producer);
        await connection.SubscribeAsync(["test/#", "other/+"]);
        await connection.SubscribeAsync(["test/#"]); // already subscribed: no-op
        Assert.Equal(["test/#", "other/+"], producer.Subscriptions.Slots);

        await PublishAsync(
            new MqttApplicationMessageBuilder().WithTopic("test/a").WithPayload("one").WithRetainFlag().Build(),
            new MqttApplicationMessageBuilder().WithTopic("test/b").WithPayload("two")
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
                .WithContentType("text/plain")
                .WithUserProperty("k", "v"u8.ToArray())
                .Build());
        await WaitForAsync(() => producer.ReceivedCount >= 2);
        pipeline.ProcessAvailable();

        TopicTree tree = pipeline.Tree;
        int a = tree.Find(0, "test/a");
        int b = tree.Find(0, "test/b");
        Assert.Equal(1, tree.GetOwnCount(a));
        Assert.True(pipeline.Window.TryGetLatest(b, out MessageView message));
        Assert.Equal("two", Encoding.UTF8.GetString(message.Payload));
        Assert.Equal(1, message.Qos);

        if (version == MqttVersion.V500)
        {
            MessagePropertyReader props = new MessagePropertyReader(message.Properties);
            Assert.True(props.MoveNext());
            Assert.Equal(MessagePropertyKind.ContentType, props.Kind);
            Assert.True(props.MoveNext());
            Assert.Equal(MessagePropertyKind.UserProperty, props.Kind);
            Assert.Equal("k", Encoding.UTF8.GetString(props.Name));
        }

        await connection.UnsubscribeAsync(["test/#", "never"]);
        await connection.UnsubscribeAsync(["never"]); // nothing to do
        Assert.Equal([null, "other/+"], producer.Subscriptions.Slots);
        await connection.DisconnectAsync();
        Assert.False(connection.IsConnected);
        await connection.DisconnectAsync(); // idempotent
    }

    [Fact]
    public async Task Connects_with_credentials_and_tls()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        await using BrokerConnection connection = new BrokerConnection(pipeline.AddConnection("tls"), new BrokerConnectionOptions
        {
            Host = "127.0.0.1",
            Port = _tlsPort,
            UseTls = true,
            AllowUntrustedCertificates = true,
            Username = "user",
            Password = "secret",
        });
        await connection.ConnectAsync();
        Assert.True(connection.IsConnected);
    }

    [Fact]
    public async Task Rejects_untrusted_certificate_unless_allowed()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        await using BrokerConnection connection = new BrokerConnection(pipeline.AddConnection("tls"), new BrokerConnectionOptions
        {
            Host = "127.0.0.1",
            Port = _tlsPort,
            UseTls = true,
        });
        await Assert.ThrowsAnyAsync<Exception>(() => connection.ConnectAsync());
        Assert.False(connection.IsConnected);
    }

    [Fact]
    public async Task Wrong_credentials_fail()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        await using BrokerConnection connection = new BrokerConnection(pipeline.AddConnection("x"), new BrokerConnectionOptions
        {
            Host = "127.0.0.1",
            Port = _port,
            Username = "user",
            Password = "wrong",
        });
        await Assert.ThrowsAnyAsync<Exception>(() => connection.ConnectAsync());
    }

    [Fact]
    public void Encodes_all_mqtt5_properties()
    {
        MqttApplicationMessage message = new MqttApplicationMessageBuilder()
            .WithTopic("t")
            .WithContentType("ct")
            .WithResponseTopic("rt")
            .WithCorrelationData([1, 2])
            .WithMessageExpiryInterval(30)
            .WithPayloadFormatIndicator(MqttPayloadFormatIndicator.CharacterData)
            .WithUserProperty("a", "1"u8.ToArray())
            .WithSubscriptionIdentifier(9)
            .Build();
        ReusableBufferWriter buffer = new BrokerScope.Core.Memory.ReusableBufferWriter();
        BrokerConnection.EncodeProperties(message, buffer);

        List<MessagePropertyKind> kinds = new List<MessagePropertyKind>();
        MessagePropertyReader reader = new MessagePropertyReader(buffer.WrittenSpan);
        while (reader.MoveNext())
        {
            kinds.Add(reader.Kind);
        }

        Assert.Equal(
            [
                MessagePropertyKind.ContentType, MessagePropertyKind.ResponseTopic, MessagePropertyKind.CorrelationData,
                MessagePropertyKind.MessageExpiryInterval, MessagePropertyKind.PayloadFormatIndicator,
                MessagePropertyKind.UserProperty, MessagePropertyKind.SubscriptionIdentifier,
            ],
            kinds);

        buffer.Clear();
        BrokerConnection.EncodeProperties(new MqttApplicationMessageBuilder().WithTopic("t").Build(), buffer);
        Assert.Equal(0, buffer.WrittenCount);
    }

    [Theory]
    [InlineData(MqttVersion.V500)]
    [InlineData(MqttVersion.V311)]
    public async Task Publishes_messages_with_properties(MqttVersion version)
    {
        using IngestPipeline pipeline = new IngestPipeline();
        IngestProducer producer = pipeline.AddConnection("local");
        await using BrokerConnection connection = new BrokerConnection(producer, new BrokerConnectionOptions
        {
            Host = "127.0.0.1",
            Port = _port,
            ProtocolVersion = version,
            ClientId = "publisher-" + version,
        });
        await connection.ConnectAsync();
        await connection.SubscribeAsync(["pub/#"]);

        await connection.PublishAsync(new PublishRequest
        {
            Topic = "pub/a",
            Payload = "hello"u8.ToArray(),
            Qos = 1,
            Retain = true,
            PayloadIsUtf8 = true,
            ContentType = "text/plain",
            ResponseTopic = "pub/reply",
            CorrelationData = [1, 2],
            MessageExpiryInterval = 60,
            UserProperties = [new("k", "v")],
        });
        await WaitForAsync(() => producer.ReceivedCount >= 1);
        pipeline.ProcessAvailable();

        int node = pipeline.Tree.Find(0, "pub/a");
        Assert.True(pipeline.Window.TryGetLatest(node, out MessageView message));
        Assert.Equal("hello", Encoding.UTF8.GetString(message.Payload));
        Assert.Equal(1, message.Qos);
        Assert.Equal(version == MqttVersion.V500, message.Properties.Length > 0);
    }


    private async Task PublishAsync(params MqttApplicationMessage[] messages)
    {
        using IMqttClient client = new MqttClientFactory().CreateMqttClient();
        await client.ConnectAsync(new MqttClientOptionsBuilder()
            .WithTcpServer("127.0.0.1", _port)
            .WithProtocolVersion(MqttProtocolVersion.V500)
            .Build());
        foreach (MqttApplicationMessage message in messages)
        {
            await client.PublishAsync(message);
        }

        await client.DisconnectAsync();
    }

    private static async Task WaitForAsync(Func<bool> condition)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "Timed out.");
            await Task.Delay(10);
        }
    }

    private static int FreePort()
    {
        using TcpListener listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static X509Certificate2 CreateSelfSignedCertificate()
    {
        using RSA rsa = RSA.Create(2048);
        CertificateRequest request = new CertificateRequest("CN=localhost", rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        using X509Certificate2 cert = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        return X509CertificateLoader.LoadPkcs12(cert.Export(X509ContentType.Pfx), null);
    }
}
