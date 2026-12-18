using System.Diagnostics;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Tree;
using BrokerScope.Core.Window;

namespace BrokerScope.Benchmarks;

/// <summary>Managed memory per topic (tree) and per message (window).</summary>
internal static class Footprint
{
    public static void Run(int topicCount)
    {
        Console.WriteLine(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"Footprint: {topicCount:N0} topics (8 levels, ~40 chars)"));
        Console.WriteLine();
        Console.WriteLine("| Component | managed MB | bytes per item |");
        Console.WriteLine("|---|---:|---:|");

        long baseline = Measure();
        string[] topics = TestData.Topics(topicCount);
        long afterTopics = Measure();
        Row("topic strings (received from MQTT client)", afterTopics - baseline, topicCount);

        TopicTree? tree = new TopicTree(previewBytes: 64);
        int conn = tree.AddConnection("bench");
        byte[] payload = TestData.JsonPayload();
        for (int i = 0; i < topics.Length; i++)
        {
            tree.RecordMessage(tree.GetOrAddTopic(conn, topics[i]), i, payload);
        }

        long afterTree = Measure();
        Row($"topic tree ({tree.NodeCount:N0} nodes, 64 B preview)", afterTree - afterTopics, topicCount);

        const int windowMessages = 200_000;
        MessageWindow? window = new MessageWindow(perTopicLimit: 50, memoryCapBytes: long.MaxValue);
        for (int i = 0; i < windowMessages; i++)
        {
            window.Add(i % topicCount, i, 1, false, [], payload);
        }

        long afterWindow = Measure();
        Row($"message window ({windowMessages:N0} x 1 KB payload)", afterWindow - afterTree, windowMessages);
        Console.WriteLine(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"| window accounted (UsedBytes) | {window.UsedBytes / 1024.0 / 1024.0:N1} | {(double)window.UsedBytes / windowMessages:N0} |"));
        GC.KeepAlive(tree);
        GC.KeepAlive(window);
        GC.KeepAlive(topics);

        // Full pipeline with default options: one message per topic.
        tree = null;
        window = null;
        long beforePipeline = Measure();
        using (IngestPipeline pipeline = new IngestPipeline())
        {
            IngestProducer producer = pipeline.AddConnection("bench");
            pipeline.Start();
            foreach (string topic in topics)
            {
                producer.TryWrite(topic, 1, false, [], payload);
            }

            while (pipeline.ProcessedCount < topics.Length)
            {
                Thread.Sleep(1);
            }

            long afterPipeline = Measure();
            Row("pipeline: tree + window (256 MB cap) + 64 MB ingest buffer", afterPipeline - beforePipeline, topicCount);
            using Process process = Process.GetCurrentProcess();
            Console.WriteLine();
            Console.WriteLine(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"Process working set: {process.WorkingSet64 / 1024 / 1024:N0} MB"));
        }
    }

    private static long Measure()
    {
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        return GC.GetTotalMemory(forceFullCollection: true);
    }

    private static void Row(string name, long bytes, int items) =>
        Console.WriteLine(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"| {name} | {bytes / 1024.0 / 1024.0:N1} | {(double)bytes / items:N0} |"));
}
