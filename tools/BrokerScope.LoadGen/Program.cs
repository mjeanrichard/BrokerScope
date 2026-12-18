using System.Diagnostics;
using System.Globalization;
using System.Text;
using MQTTnet;
using MQTTnet.Protocol;

namespace BrokerScope.LoadGen;

/// <summary>
/// Publishes generated MQTT traffic for testing BrokerScope:
/// a topic tree under a prefix, JSON / text / binary payloads, at a target rate.
/// </summary>
internal static class Program
{
    private const string Usage = """
        Usage: BrokerScope.LoadGen [options]
          --host <h>        broker host (localhost)
          --port <p>        broker port (1883)
          --rate <n>        total messages/s, 0 = as fast as possible (1000)
          --topics <n>      distinct topics (1000)
          --prefix <s>      topic prefix (loadgen)
          --payload <k>     json | text | binary | mixed (json)
          --size <bytes>    approximate payload size (200)
          --publishers <n>  parallel client connections (1)
          --duration <s>    stop after seconds, 0 = until Ctrl+C (0)
          --qos <0|1|2>     QoS (0)
          --retain          set the retain flag
        """;

    private static readonly string[] s_levels = ["area", "line", "cell", "device", "sensor"];

    public static async Task<int> Main(string[] args)
    {
        Options options;
        try
        {
            options = Options.Parse(args);
        }
        catch (ArgumentException ex)
        {
            Console.Error.WriteLine(ex.Message);
            Console.Error.WriteLine(Usage);
            return 2;
        }

        if (options.Help)
        {
            Console.WriteLine(Usage);
            return 0;
        }

        using CancellationTokenSource cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };
        if (options.DurationSeconds > 0)
        {
            cts.CancelAfter(TimeSpan.FromSeconds(options.DurationSeconds));
        }

        string[] topics = CreateTopics(options.Prefix, options.Topics);
        long published = 0;
        List<IMqttClient> clients = [];
        try
        {
            for (int i = 0; i < options.Publishers; i++)
            {
                IMqttClient client = new MqttClientFactory().CreateMqttClient();
                await client.ConnectAsync(
                    new MqttClientOptionsBuilder()
                        .WithTcpServer(options.Host, options.Port)
                        .WithClientId($"brokerscope-loadgen-{Environment.ProcessId}-{i}")
                        .Build(),
                    cts.Token);
                clients.Add(client);
            }

            Console.WriteLine($"Publishing to {options.Host}:{options.Port}: {topics.Length} topics, {options.Payload} ~{options.Size} B, " +
                (options.Rate > 0 ? $"{options.Rate} msg/s" : "max rate") + $", {options.Publishers} publisher(s). Ctrl+C to stop.");

            Task reporter = ReportAsync(() => Interlocked.Read(ref published), cts.Token);
            double perPublisherRate = options.Rate / (double)options.Publishers;
            Task[] publishers = clients.Select((client, index) => Task.Run(() => PublishAsync(
                client, index, options, topics, perPublisherRate, () => Interlocked.Increment(ref published), cts.Token))).ToArray();
            await Task.WhenAll(publishers);
            await reporter;
        }
        catch (OperationCanceledException)
        {
            // Stopped.
        }
        catch (Exception ex) when (ex is MQTTnet.Exceptions.MqttCommunicationException or InvalidOperationException)
        {
            Console.Error.WriteLine($"Error: {ex.Message}");
            return 1;
        }
        finally
        {
            foreach (IMqttClient client in clients)
            {
                if (client.IsConnected)
                {
                    await client.DisconnectAsync();
                }

                client.Dispose();
            }
        }

        Console.WriteLine($"Published {published:N0} messages.");
        return 0;
    }

    /// <summary>Topics spread over a tree with up to 10 children per level, e.g. loadgen/area3/line4/cell7.</summary>
    private static string[] CreateTopics(string prefix, int count)
    {
        int depth = Math.Max(1, (int)Math.Ceiling(Math.Log10(Math.Max(count, 2))));
        string[] topics = new string[count];
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++)
        {
            sb.Clear().Append(prefix);
            int value = i;
            int[] digits = new int[depth];
            for (int d = depth - 1; d >= 0; d--)
            {
                digits[d] = value % 10;
                value /= 10;
            }

            for (int d = 0; d < depth; d++)
            {
                sb.Append('/').Append(s_levels[Math.Min(d, s_levels.Length - 1)]).Append(digits[d].ToString(CultureInfo.InvariantCulture));
            }

            topics[i] = sb.ToString();
        }

        return topics;
    }

    private static async Task PublishAsync(
        IMqttClient client, int index, Options options, string[] topics, double rate, Func<long> onPublished, CancellationToken cancellationToken)
    {
        Random random = new Random(index);
        MqttApplicationMessage message = new MqttApplicationMessageBuilder()
            .WithTopic(topics[0])
            .WithQualityOfServiceLevel((MqttQualityOfServiceLevel)options.Qos)
            .WithRetainFlag(options.Retain)
            .Build();
        Stopwatch clock = Stopwatch.StartNew();
        long sent = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            if (rate > 0)
            {
                double due = sent / rate;
                double ahead = due - clock.Elapsed.TotalSeconds;
                if (ahead > 0.002)
                {
                    await Task.Delay(TimeSpan.FromSeconds(ahead), cancellationToken);
                }
            }

            int topicIndex = (int)((sent * options.Publishers) + index) % topics.Length;
            message.Topic = topics[topicIndex];
            message.PayloadSegment = CreatePayload(options, random, sent, topicIndex);
            await client.PublishAsync(message, cancellationToken);
            sent++;
            onPublished();
        }
    }

    private static ArraySegment<byte> CreatePayload(Options options, Random random, long sequence, int topicIndex)
    {
        string kind = options.Payload == "mixed" ? (topicIndex % 3) switch { 0 => "json", 1 => "text", _ => "binary" } : options.Payload;
        switch (kind)
        {
            case "binary":
            {
                byte[] bytes = new byte[options.Size];
                random.NextBytes(bytes);
                return bytes;
            }

            case "text":
            {
                string text = string.Create(CultureInfo.InvariantCulture, $"value={random.NextDouble() * 100:F2} seq={sequence}");
                return Encoding.UTF8.GetBytes(text.PadRight(options.Size, '.'));
            }

            default:
            {
                string json = string.Create(
                    CultureInfo.InvariantCulture,
                    $"{{\"seq\":{sequence},\"ts\":\"{DateTime.UtcNow:O}\",\"value\":{random.NextDouble() * 100:F3},\"ok\":true");
                int padding = Math.Max(0, options.Size - json.Length - 10);
                return Encoding.UTF8.GetBytes(json + ",\"pad\":\"" + new string('x', padding) + "\"}");
            }
        }
    }

    private static async Task ReportAsync(Func<long> published, CancellationToken cancellationToken)
    {
        long last = 0;
        using PeriodicTimer timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken))
            {
                long now = published();
                Console.WriteLine($"{now:N0} published, {now - last:N0} msg/s");
                last = now;
            }
        }
        catch (OperationCanceledException)
        {
            // Stopped.
        }
    }

    private sealed class Options
    {
        public string Host { get; private set; } = "localhost";

        public int Port { get; private set; } = 1883;

        public int Rate { get; private set; } = 1000;

        public int Topics { get; private set; } = 1000;

        public string Prefix { get; private set; } = "loadgen";

        public string Payload { get; private set; } = "json";

        public int Size { get; private set; } = 200;

        public int Publishers { get; private set; } = 1;

        public int DurationSeconds { get; private set; }

        public int Qos { get; private set; }

        public bool Retain { get; private set; }

        public bool Help { get; private set; }

        public static Options Parse(string[] args)
        {
            Options o = new Options();
            for (int i = 0; i < args.Length; i++)
            {
                string arg = args[i];
                switch (arg)
                {
                    case "-h" or "--help": o.Help = true; break;
                    case "--retain": o.Retain = true; break;
                    case "--host": o.Host = Value(args, ref i); break;
                    case "--prefix": o.Prefix = Value(args, ref i); break;
                    case "--payload":
                        o.Payload = Value(args, ref i);
                        if (o.Payload is not ("json" or "text" or "binary" or "mixed"))
                        {
                            throw new ArgumentException($"Unknown payload kind: {o.Payload}");
                        }

                        break;
                    case "--port": o.Port = Int(args, ref i, 1, 65535); break;
                    case "--rate": o.Rate = Int(args, ref i, 0, int.MaxValue); break;
                    case "--topics": o.Topics = Int(args, ref i, 1, 10_000_000); break;
                    case "--size": o.Size = Int(args, ref i, 0, 64 * 1024 * 1024); break;
                    case "--publishers": o.Publishers = Int(args, ref i, 1, 256); break;
                    case "--duration": o.DurationSeconds = Int(args, ref i, 0, int.MaxValue); break;
                    case "--qos": o.Qos = Int(args, ref i, 0, 2); break;
                    default: throw new ArgumentException($"Unknown option: {arg}");
                }
            }

            return o;
        }

        private static string Value(string[] args, ref int i) =>
            ++i < args.Length ? args[i] : throw new ArgumentException($"Missing value for {args[i - 1]}");

        private static int Int(string[] args, ref int i, int min, int max)
        {
            string value = Value(args, ref i);
            if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out int result) || result < min || result > max)
            {
                throw new ArgumentException($"Invalid value for {args[i - 1]}: {value}");
            }

            return result;
        }
    }
}
