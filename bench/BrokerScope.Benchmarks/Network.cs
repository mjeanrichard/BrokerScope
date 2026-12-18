using System.Diagnostics;
using System.Globalization;
using BrokerScope.Core.Ingest;
using BrokerScope.Mqtt;
using MQTTnet;
using MQTTnet.Protocol;
using System.Net;
using System.Net.Sockets;

namespace BrokerScope.Benchmarks;

/// <summary>
/// Real network: MQTTnet publishers -> broker (e.g. Mosquitto in Docker) ->
/// BrokerConnection -> pipeline. Measures what actually arrives, including
/// MQTTnet's own per-message allocations.
/// </summary>
internal static class Network
{
    public static async Task RunAsync(string host, int port, int messages, int publishers)
    {
        string[] topics = TestData.Topics(10_000);
        byte[] payload = TestData.JsonPayload();
        using IngestPipeline pipeline = new IngestPipeline();
        IngestProducer producer = pipeline.AddConnection("network");
        await using BrokerConnection connection = new BrokerConnection(producer, new BrokerConnectionOptions { Host = host, Port = port, ClientId = "brokerscope-bench" });
        await connection.ConnectAsync();
        await connection.SubscribeAsync(["site/#"]);
        pipeline.Start();

        List<IMqttClient> clients = new List<IMqttClient>();
        for (int i = 0; i < publishers; i++)
        {
            IMqttClient client = new MqttClientFactory().CreateMqttClient();
            await client.ConnectAsync(new MqttClientOptionsBuilder().WithTcpServer(host, port).WithClientId($"bench-pub-{i}").Build());
            clients.Add(client);
        }

        GC.Collect();
        int gc0 = GC.CollectionCount(0);
        int gc1 = GC.CollectionCount(1);
        int gc2 = GC.CollectionCount(2);
        long allocated = GC.GetTotalAllocatedBytes(precise: true);
        Stopwatch sw = Stopwatch.StartNew();

        int perPublisher = messages / publishers;
        await Task.WhenAll(clients.Select((client, index) => Task.Run(async () =>
        {
            MqttApplicationMessage message = new MqttApplicationMessageBuilder().WithTopic(topics[index]).WithPayload(payload).WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtMostOnce).Build();
            for (int i = 0; i < perPublisher; i++)
            {
                message.Topic = topics[((i * publishers) + index) % topics.Length];
                await client.PublishAsync(message);
            }
        })));
        double publishSeconds = sw.Elapsed.TotalSeconds;

        // Wait until no more messages arrive.
        long last = -1L;
        while (pipeline.ProcessedCount != last)
        {
            last = pipeline.ProcessedCount;
            await Task.Delay(500);
        }

        double seconds = sw.Elapsed.TotalSeconds - 0.5;
        long received = pipeline.ProcessedCount;
        double allocPerMessage = (double)(GC.GetTotalAllocatedBytes(precise: true) - allocated) / Math.Max(1, received);
        using Process process = Process.GetCurrentProcess();
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"Network: {messages:N0} x {payload.Length} B QoS 0 via {host}:{port}, {publishers} publishers (in this process)"));
        Console.WriteLine();
        Console.WriteLine("| published msg/s | received | received msg/s | alloc B/msg (incl. publishers + MQTTnet) | GC 0/1/2 | dropped | WS MB |");
        Console.WriteLine("|---:|---:|---:|---:|---|---:|---:|");
        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"| {messages / publishSeconds:N0} | {received:N0} | {received / seconds:N0} | {allocPerMessage:N0} | {GC.CollectionCount(0) - gc0}/{GC.CollectionCount(1) - gc1}/{GC.CollectionCount(2) - gc2} | {producer.DroppedCount} | {process.WorkingSet64 / 1024 / 1024:N0} |"));

        foreach (IMqttClient client in clients)
        {
            await client.DisconnectAsync();
            client.Dispose();
        }
    }

    /// <summary>
    /// Raw TCP server that answers CONNECT/SUBSCRIBE and then streams pre-encoded
    /// MQTT 3.1.1 QoS 0 PUBLISH packets as fast as the client reads them. Measures
    /// the receive path (MQTTnet client + BrokerConnection + pipeline) in isolation.
    /// </summary>
    public static async Task RunBlastAsync(int messages, bool rawClient = false)
    {
        string[] topics = TestData.Topics(10_000);
        byte[] payload = TestData.JsonPayload();
        const int packetsPerBlock = 1000;
        byte[] block = BuildPublishBlock(topics, payload, packetsPerBlock);
        int blocks = messages / packetsPerBlock;

        using TcpListener listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        Task serverTask = Task.Run(async () =>
        {
            using TcpClient socket = await listener.AcceptTcpClientAsync();
            NetworkStream stream = socket.GetStream();
            await ReadPacketAsync(stream); // CONNECT
            await stream.WriteAsync(new byte[] { 0x20, 0x02, 0x00, 0x00 });
            byte[] subscribe = await ReadPacketAsync(stream);
            await stream.WriteAsync(new byte[] { 0x90, 0x03, subscribe[0], subscribe[1], 0x00 });
            for (int i = 0; i < blocks; i++)
            {
                await stream.WriteAsync(block);
            }

            await ReadPacketAsync(stream); // wait for DISCONNECT / close
        });

        if (rawClient)
        {
            await RunRawClientAsync(port, (long)blocks * packetsPerBlock);
            await serverTask;
            return;
        }

        using IngestPipeline pipeline = new IngestPipeline();
        IngestProducer producer = pipeline.AddConnection("blast");
        await using BrokerConnection connection = new BrokerConnection(producer, new BrokerConnectionOptions
        {
            Host = "127.0.0.1",
            Port = port,
            ProtocolVersion = MqttVersion.V311,
            KeepAlive = TimeSpan.Zero,
        });
        await connection.ConnectAsync();
        GC.Collect();
        int gc0 = GC.CollectionCount(0);
        int gc1 = GC.CollectionCount(1);
        int gc2 = GC.CollectionCount(2);
        long allocated = GC.GetTotalAllocatedBytes(precise: true);
        Stopwatch sw = Stopwatch.StartNew();
        pipeline.Start();
        await connection.SubscribeAsync(["site/#"]);
        long expected = (long)blocks * packetsPerBlock;
        while (pipeline.ProcessedCount < expected)
        {
            await Task.Delay(1);
        }

        sw.Stop();
        double allocPerMessage = (double)(GC.GetTotalAllocatedBytes(precise: true) - allocated) / expected;
        using Process process = Process.GetCurrentProcess();
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"Receive path: {expected:N0} x {payload.Length} B QoS 0 PUBLISH over loopback TCP (MQTT 3.1.1), 10,000 topics"));
        Console.WriteLine();
        Console.WriteLine("| msg/s | MB/s | alloc B/msg (MQTTnet client + ours) | GC 0/1/2 | dropped | WS MB |");
        Console.WriteLine("|---:|---:|---:|---|---:|---:|");
        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"| {expected / sw.Elapsed.TotalSeconds:N0} | {expected * (double)payload.Length / 1024 / 1024 / sw.Elapsed.TotalSeconds:N0} | {allocPerMessage:N0} | {GC.CollectionCount(0) - gc0}/{GC.CollectionCount(1) - gc1}/{GC.CollectionCount(2) - gc2} | {producer.DroppedCount} | {process.WorkingSet64 / 1024 / 1024:N0} |"));
        await connection.DisconnectAsync();
        await serverTask;
    }

    /// <summary>MQTTnet client with an empty handler: the library's own ceiling.</summary>
    private static async Task RunRawClientAsync(int port, long expected)
    {
        using IMqttClient client = new MqttClientFactory().CreateMqttClient();
        long received = 0;
        client.ApplicationMessageReceivedAsync += _ =>
        {
            received++;
            return Task.CompletedTask;
        };
        await client.ConnectAsync(new MqttClientOptionsBuilder().WithTcpServer("127.0.0.1", port)
            .WithProtocolVersion(MQTTnet.Formatter.MqttProtocolVersion.V311).WithKeepAlivePeriod(TimeSpan.Zero).Build());
        GC.Collect();
        long allocated = GC.GetTotalAllocatedBytes(precise: true);
        int gc2 = GC.CollectionCount(2);
        Stopwatch sw = Stopwatch.StartNew();
        await client.SubscribeAsync("site/#");
        while (Volatile.Read(ref received) < expected)
        {
            await Task.Delay(1);
        }

        sw.Stop();
        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"Raw MQTTnet client (empty handler): {expected / sw.Elapsed.TotalSeconds:N0} msg/s, {(double)(GC.GetTotalAllocatedBytes(precise: true) - allocated) / expected:N0} B/msg, gen2 GCs {GC.CollectionCount(2) - gc2}"));
        await client.DisconnectAsync();
    }

    private static byte[] BuildPublishBlock(string[] topics, byte[] payload, int count)
    {
        using MemoryStream ms = new MemoryStream();
        for (int i = 0; i < count; i++)
        {
            byte[] topic = System.Text.Encoding.UTF8.GetBytes(topics[(i * 7) % topics.Length]);
            int remaining = 2 + topic.Length + payload.Length;
            ms.WriteByte(0x30);
            do
            {
                byte b = (byte)(remaining % 128);
                remaining /= 128;
                ms.WriteByte(remaining > 0 ? (byte)(b | 0x80) : b);
            }
            while (remaining > 0);

            ms.WriteByte((byte)(topic.Length >> 8));
            ms.WriteByte((byte)topic.Length);
            ms.Write(topic);
            ms.Write(payload);
        }

        return ms.ToArray();
    }

    /// <summary>Reads one MQTT packet and returns its variable header + payload.</summary>
    private static async Task<byte[]> ReadPacketAsync(NetworkStream stream)
    {
        byte[] header = new byte[1];
        if (await stream.ReadAsync(header) == 0)
        {
            return [];
        }

        int length = 0;
        int shift = 0;
        while (true)
        {
            await stream.ReadExactlyAsync(header);
            length |= (header[0] & 0x7F) << shift;
            shift += 7;
            if ((header[0] & 0x80) == 0)
            {
                break;
            }
        }

        byte[] body = new byte[length];
        await stream.ReadExactlyAsync(body);
        return body;
    }
}