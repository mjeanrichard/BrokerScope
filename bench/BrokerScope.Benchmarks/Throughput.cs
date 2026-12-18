using System.Diagnostics;
using System.Globalization;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Recording;
using BrokerScope.Core.Topics;

namespace BrokerScope.Benchmarks;

/// <summary>
/// End-to-end throughput: a producer thread writes as fast as possible, the
/// pipeline thread updates tree + window and (optionally) records to disk.
/// No network: this is the upper bound of the backend.
/// </summary>
internal static class Throughput
{
    private const int Warmup = 400_000; // creates all topics and fills the window to its cap

    public static void Run(int messages)
    {
        Out($"Throughput: {messages:N0} messages, ~1 KB JSON payload, 100,000 topics, 2 overlapping subscriptions, {Environment.ProcessorCount} cores");
        Out("");
        Out("| Scenario | msg/s | payload MB/s | written MB/s | alloc B/msg | GC 0/1/2 | dropped | peak WS MB |");
        Out("|---|---:|---:|---:|---:|---|---:|---:|");
        Scenario("tree + window only", messages, _ => null, 0);
        Scenario("single-file recording, classify inline", messages, SingleFile, 0);
        Scenario("single-file recording", messages, SingleFile, null);
        Scenario("per-subscription recording", messages, dir => new PerSubscriptionRecordingSink(dir), null);
    }

    private static SingleFileRecordingSink SingleFile(string dir) =>
        new(Path.Combine(dir, "rec.jsonl"), new RecordingOptions());

    private static void Scenario(string name, int messages, Func<string, RecordingSink?> createSink, int? classifierThreads)
    {
        string dir = Path.Combine(Path.GetTempPath(), "brokerscope-bench", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            string[] topics = TestData.Topics(100_000);
            byte[] payload = TestData.JsonPayload();
            IngestPipelineOptions options = classifierThreads is { } threads
                ? new IngestPipelineOptions { ClassifierThreads = threads }
                : new IngestPipelineOptions();
            using IngestPipeline pipeline = new IngestPipeline(options);
            IngestProducer producer = pipeline.AddConnection("bench");
            producer.Subscriptions = SubscriptionSet.Empty.With(["site/#", "site/+/line/+/machine/+/sensor/4"]);
            RecordingSink? sink = createSink(dir);
            if (sink is not null)
            {
                pipeline.AddSink(sink);
            }

            pipeline.Start();
            for (int i = 0; i < Warmup; i++)
            {
                producer.TryWrite(topics[i % topics.Length], 1, false, [], payload);
            }

            WaitFor(() => pipeline.ProcessedCount == Warmup);

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            int gc0 = GC.CollectionCount(0);
            int gc1 = GC.CollectionCount(1);
            int gc2 = GC.CollectionCount(2);
            long allocated = GC.GetTotalAllocatedBytes(precise: true);
            long written = sink?.BytesWritten ?? 0;
            Stopwatch sw = Stopwatch.StartNew();

            Thread writer = new Thread(() =>
            {
                for (int i = 0; i < messages; i++)
                {
                    producer.TryWrite(topics[(i * 31) % topics.Length], 1, false, [], payload);
                }
            });
            writer.Start();
            writer.Join();
            WaitFor(() => pipeline.ProcessedCount == Warmup + messages);
            long writtenBytes = (sink?.BytesWritten ?? 0) - written;
            if (sink is not null)
            {
                pipeline.RemoveSinkAsync(sink).GetAwaiter().GetResult();
            }

            sw.Stop();
            double seconds = sw.Elapsed.TotalSeconds;
            double allocPerMessage = (double)(GC.GetTotalAllocatedBytes(precise: true) - allocated) / messages;
            using Process process = Process.GetCurrentProcess();
            Out(
                $"| {name} | {messages / seconds:N0} | {messages * (double)payload.Length / 1024 / 1024 / seconds:N0} | " +
                $"{writtenBytes / 1024.0 / 1024.0 / seconds:N0} | {allocPerMessage:N2} | " +
                $"{GC.CollectionCount(0) - gc0}/{GC.CollectionCount(1) - gc1}/{GC.CollectionCount(2) - gc2} | " +
                $"{producer.DroppedCount} | {process.PeakWorkingSet64 / 1024 / 1024:N0} |");
            if (sink is { Status: not RecordingStatus.Completed })
            {
                Out($"  sink status: {sink.Status} {sink.Error?.Message}");
            }
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    private static void Out(FormattableString text) => Console.WriteLine(text.ToString(CultureInfo.InvariantCulture));

    private static void Out(string text) => Console.WriteLine(text);

    private static void WaitFor(Func<bool> condition)
    {
        while (!condition())
        {
            Thread.Sleep(1);
        }
    }
}
