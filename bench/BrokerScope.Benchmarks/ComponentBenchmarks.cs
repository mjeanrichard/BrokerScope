using BenchmarkDotNet.Attributes;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Messages;
using BrokerScope.Core.Recording;
using BrokerScope.Core.Topics;
using BrokerScope.Core.Tree;
using BrokerScope.Core.Window;

namespace BrokerScope.Benchmarks;

[MemoryDiagnoser]
public class TopicMatchBenchmarks
{
    private readonly SubscriptionSet _subscriptions = SubscriptionSet.Empty.With(["site/+/line/#", "site/3/line/17/machine/+/sensor/4", "other/#", "$share/g/site/#"]);

    [Benchmark]
    public bool MatchWildcard() => TopicFilter.Matches("site/+/line/+/machine/#", "site/3/line/17/machine/912/sensor/4");

    [Benchmark]
    public ulong MatchSubscriptionSet() => _subscriptions.Match("site/3/line/17/machine/912/sensor/4");
}

[MemoryDiagnoser]
public class PayloadClassifierBenchmarks
{
    private readonly byte[] _json = TestData.JsonPayload();
    private readonly byte[] _text = TestData.TextPayload();
    private readonly byte[] _binary = TestData.BinaryPayload();

    [Benchmark]
    public PayloadKind Json1K() => PayloadClassifier.Classify(_json);

    [Benchmark]
    public PayloadKind Text1K() => PayloadClassifier.Classify(_text);

    [Benchmark]
    public PayloadKind Binary1K() => PayloadClassifier.Classify(_binary);
}

[MemoryDiagnoser]
public class TopicTreeBenchmarks
{
    private const int Ops = 1024;
    private readonly TopicTree _tree = new();
    private readonly byte[] _payload = TestData.JsonPayload();
    private string[] _topics = [];
    private int _connection;

    [GlobalSetup]
    public void Setup()
    {
        _connection = _tree.AddConnection("bench");
        _topics = TestData.Topics(100_000);
        foreach (string topic in _topics)
        {
            _tree.GetOrAddTopic(_connection, topic);
        }
    }

    /// <summary>Lookup + record on an existing topic (the per-message hot path).</summary>
    [Benchmark(OperationsPerInvoke = Ops)]
    public void LookupAndRecord()
    {
        for (int i = 0; i < Ops; i++)
        {
            int id = _tree.GetOrAddTopic(_connection, _topics[(i * 97) % _topics.Length]);
            _tree.RecordMessage(id, i, _payload);
        }
    }
}

[MemoryDiagnoser]
public class MessageWindowBenchmarks
{
    private const int Ops = 1024;
    private readonly MessageWindow _window = new(perTopicLimit: 50, memoryCapBytes: 64L * 1024 * 1024);
    private readonly byte[] _payload = TestData.JsonPayload();
    private readonly byte[] _properties = new byte[24];
    private int _i;

    [GlobalSetup]
    public void Setup()
    {
        for (int i = 0; i < 200_000; i++)
        {
            Add();
        }
    }

    /// <summary>Add with eviction (steady state at the memory cap).</summary>
    [Benchmark(OperationsPerInvoke = Ops)]
    public void AddSteadyState()
    {
        for (int i = 0; i < Ops; i++)
        {
            Add();
        }
    }

    private void Add()
    {
        _window.Add(_i % 10_000, _i, 1, false, _properties, _payload);
        _i++;
    }
}

[MemoryDiagnoser]
public class JsonlFormatterBenchmarks
{
    private readonly JsonlFormatter _formatter = new();
    private readonly byte[] _json = TestData.JsonPayload();
    private readonly byte[] _text = TestData.TextPayload();
    private readonly byte[] _binary = TestData.BinaryPayload();
    private readonly SubscriptionSet _subs = SubscriptionSet.Empty.With(["site/#"]);

    [Benchmark]
    public int Json1K() => Format(_json);

    [Benchmark]
    public int Text1K() => Format(_text);

    [Benchmark]
    public int Binary1K() => Format(_binary);

    private int Format(byte[] payload)
    {
        RecordedMessage message = new RecordedMessage(0, "bench", "site/3/line/17/machine/912/sensor/4", 1, DateTime.UtcNow.Ticks, 1, false, [], payload, 1, _subs, PayloadClassifier.Classify(payload));
        return _formatter.Format(in message, includeSubscriptions: true).Length;
    }
}

/// <summary>Producer write + pipeline processing (tree + window), no network, no recording.</summary>
[MemoryDiagnoser]
public class PipelineBenchmarks
{
    private const int Ops = 4096;
    private IngestPipeline _pipeline = null!;
    private IngestProducer _producer = null!;
    private readonly byte[] _payload = TestData.JsonPayload();
    private string[] _topics = [];

    [GlobalSetup]
    public void Setup()
    {
        _pipeline = new IngestPipeline(new IngestPipelineOptions { WindowMemoryCapBytes = 64L * 1024 * 1024 });
        _producer = _pipeline.AddConnection("bench");
        _producer.Subscriptions = SubscriptionSet.Empty.With(["site/#", "site/+/line/+/machine/+/sensor/4"]);
        _topics = TestData.Topics(100_000);
        for (int round = 0; round < 25; round++)
        {
            WriteAndProcess(round * Ops);
        }
    }

    [GlobalCleanup]
    public void Cleanup() => _pipeline.Dispose();

    [Benchmark(OperationsPerInvoke = Ops)]
    public int WriteAndProcess() => WriteAndProcess(0);

    private int WriteAndProcess(int offset)
    {
        for (int i = 0; i < Ops; i++)
        {
            _producer.TryWrite(_topics[(offset + (i * 31)) % _topics.Length], 1, false, [], _payload);
        }

        return _pipeline.ProcessAvailable();
    }
}
