using System.Buffers;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Recording;
using BrokerScope.Core.Topics;
using BrokerScope.Core.Tree;
using BrokerScope.Core.Window;
using Microsoft.Extensions.Time.Testing;

namespace BrokerScope.Core.Tests.Ingest;

internal sealed class CollectingSink : IRecordingSink
{
    public List<(string Topic, string Payload, ulong Mask, int Connection, long Ticks)> Messages { get; } = [];

    public int Batches { get; private set; }

    public int Completed { get; private set; }

    public int? CompletedOnThread { get; private set; }

    public void Write(in RecordedMessage message) =>
        Messages.Add((message.Topic, System.Text.Encoding.UTF8.GetString(message.Payload), message.SubscriptionMask, message.ConnectionIndex, message.TimestampTicks));

    public void EndBatch() => Batches++;

    public void Complete()
    {
        Completed++;
        CompletedOnThread = Environment.CurrentManagedThreadId;
    }
}

public class IngestPipelineOptionsTests
{
    [Fact]
    public void Validates()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new IngestPipeline(new IngestPipelineOptions { IngestBufferBytes = 10 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new IngestPipeline(new IngestPipelineOptions { IngestQueueEntries = 3 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new IngestPipeline(new IngestPipelineOptions { IngestQueueEntries = 1 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new IngestPipeline(new IngestPipelineOptions { MaxBatchSize = 0 }));
        Assert.Throws<ArgumentNullException>(() => new IngestPipeline(new IngestPipelineOptions { TimeProvider = null! }));
    }
}

public class IngestProducerTests
{
    private static IngestPipelineOptions Small(BackpressureMode mode = BackpressureMode.Drop, int bytes = 1024, int entries = 4) =>
        new() { IngestBufferBytes = bytes, IngestQueueEntries = entries, Backpressure = mode };

    [Fact]
    public void Writes_span_and_sequence_payloads()
    {
        FakeTimeProvider time = new FakeTimeProvider(new DateTimeOffset(TestUtil.Ticks, TimeSpan.Zero));
        using IngestPipeline pipeline = new IngestPipeline(new IngestPipelineOptions { TimeProvider = time });
        CollectingSink sink = new CollectingSink();
        pipeline.AddSink(sink);
        IngestProducer producer = pipeline.AddConnection("c");
        Assert.Equal("c", producer.Name);
        Assert.Equal(0, producer.ConnectionIndex);
        Assert.Equal(BackpressureMode.Block, producer.Backpressure);

        Assert.True(producer.TryWrite("a", 1, false, [], "span"u8));
        Assert.True(producer.TryWrite("a", 1, false, [], new ReadOnlySequence<byte>("single"u8.ToArray())));
        Assert.True(producer.TryWrite("a", 1, false, [7], MultiSegment("multi", "-segment")));
        Assert.Equal(3, producer.ReceivedCount);

        Assert.Equal(3, pipeline.ProcessAvailable());
        Assert.Equal(["span", "single", "multi-segment"], sink.Messages.Select(m => m.Payload));
        Assert.All(sink.Messages, m => Assert.Equal(TestUtil.Ticks, m.Ticks));
        Assert.True(pipeline.Window.TryGetLatest(pipeline.Tree.Find(0, "a"), out MessageView latest));
        Assert.Equal(new byte[] { 7 }, latest.Properties.ToArray());
    }

    [Fact]
    public void Drops_when_full_in_drop_mode()
    {
        using IngestPipeline pipeline = new IngestPipeline(Small());
        IngestProducer producer = pipeline.AddConnection("c");
        for (int i = 0; i < 4; i++)
        {
            Assert.True(producer.TryWrite("t", 0, false, [], new byte[10]));
        }

        Assert.False(producer.TryWrite("t", 0, false, [], new byte[10])); // entries full
        Assert.Equal(1, producer.DroppedCount);
        pipeline.ProcessAvailable();

        Assert.True(producer.TryWrite("t", 0, false, [], new byte[900]));
        Assert.False(producer.TryWrite("t", 0, false, [], new byte[100])); // bytes full
        Assert.False(producer.TryWrite("t", 0, false, [], MultiSegment(new string('a', 100), "b")));
        Assert.Equal(3, producer.DroppedCount);
    }

    [Fact]
    public void Drops_messages_larger_than_the_buffer()
    {
        using IngestPipeline pipeline = new IngestPipeline(Small(BackpressureMode.Block));
        IngestProducer producer = pipeline.AddConnection("c");
        Assert.False(producer.TryWrite("t", 0, false, [], new byte[2000]));
        Assert.Equal(1, producer.DroppedCount);
        Assert.Throws<ArgumentNullException>(() => producer.TryWrite(null!, 0, false, [], []));
    }

    [Fact]
    public void Wraps_around_the_byte_ring()
    {
        using IngestPipeline pipeline = new IngestPipeline(Small(bytes: 1024, entries: 8));
        CollectingSink sink = new CollectingSink();
        pipeline.AddSink(sink);
        IngestProducer producer = pipeline.AddConnection("c");
        for (int round = 0; round < 10; round++)
        {
            string payload = new string((char)('a' + round), 300 + round);
            Assert.True(producer.TryWrite("t", 0, false, [], System.Text.Encoding.UTF8.GetBytes(payload)));
            Assert.True(producer.TryWrite("t", 0, false, [], System.Text.Encoding.UTF8.GetBytes(payload)));
            pipeline.ProcessAvailable();
        }

        Assert.Equal(20, sink.Messages.Count);
        for (int round = 0; round < 10; round++)
        {
            Assert.Equal(new string((char)('a' + round), 300 + round), sink.Messages[round * 2].Payload);
        }

        Assert.Equal(0, producer.DroppedCount);
    }

    [Fact]
    public void Blocks_until_the_consumer_frees_space()
    {
        using IngestPipeline pipeline = new IngestPipeline(Small(BackpressureMode.Block, bytes: 4096, entries: 4));
        CollectingSink sink = new CollectingSink();
        pipeline.AddSink(sink);
        IngestProducer producer = pipeline.AddConnection("c");
        pipeline.Start();
        for (int i = 0; i < 2000; i++)
        {
            Assert.True(producer.TryWrite("t", 0, false, [], new byte[500]));
        }

        pipeline.Stop();
        Assert.Equal(2000, sink.Messages.Count);
        Assert.Equal(0, producer.DroppedCount);
    }

    [Fact]
    public async Task Blocked_producer_is_released_on_stop()
    {
        IngestPipeline pipeline = new IngestPipeline(Small(BackpressureMode.Block, entries: 2));
        IngestProducer producer = pipeline.AddConnection("c");
        Assert.True(producer.TryWrite("t", 0, false, [], []));
        Assert.True(producer.TryWrite("t", 0, false, [], []));
        Task<bool> blocked = Task.Run(() => producer.TryWrite("t", 0, false, [], []));
        Thread.Sleep(100);
        Assert.False(blocked.IsCompleted);
        pipeline.Dispose();
        Assert.False(await blocked.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(1, producer.DroppedCount);
        Assert.False(producer.TryWrite("t", 0, false, [], [])); // not accepting
    }

    [Fact]
    public void Subscriptions_are_validated() =>
        Assert.Throws<ArgumentNullException>(() => new IngestPipeline().AddConnection("c").Subscriptions = null!);

    [Fact]
    public void Write_and_process_allocate_nothing()
    {
        using IngestPipeline pipeline = new IngestPipeline(new IngestPipelineOptions { IngestBufferBytes = 1 << 20, IngestQueueEntries = 1024 });
        IngestProducer producer = pipeline.AddConnection("c");
        producer.Subscriptions = SubscriptionSet.Empty.With(["plant/#"]);
        byte[] payload = "{\"temperature\":21.5}"u8.ToArray();
        byte[] props = new byte[10];
        long bytes = TestUtil.Allocated(() =>
        {
            for (int i = 0; i < 500; i++)
            {
                producer.TryWrite("plant/line1/temp", 1, false, props, payload);
            }

            pipeline.ProcessAvailable();
        });
        Assert.Equal(0, bytes);
    }

    private static ReadOnlySequence<byte> MultiSegment(string a, string b)
    {
        Segment first = new Segment(System.Text.Encoding.UTF8.GetBytes(a), 0);
        Segment last = first.Append(System.Text.Encoding.UTF8.GetBytes(b));
        return new ReadOnlySequence<byte>(first, 0, last, b.Length);
    }

    private sealed class Segment : ReadOnlySequenceSegment<byte>
    {
        public Segment(byte[] data, long runningIndex)
        {
            Memory = data;
            RunningIndex = runningIndex;
        }

        public Segment Append(byte[] data)
        {
            Segment next = new Segment(data, RunningIndex + Memory.Length);
            Next = next;
            return next;
        }
    }
}

public class IngestPipelineTests
{
    [Fact]
    public void Updates_tree_window_and_sinks_with_subscription_masks()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        CollectingSink sink = new CollectingSink();
        pipeline.AddSink(sink);
        IngestProducer producer = pipeline.AddConnection("c");
        producer.Subscriptions = SubscriptionSet.Empty.With(["a/#", "a/+/c"]);
        producer.TryWrite("a/b/c", 0, false, [], "1"u8);
        producer.TryWrite("a/x", 0, false, [], "2"u8);
        producer.TryWrite("z", 0, false, [], "3"u8);
        producer.TryWrite("a/b/c", 0, false, [], "4"u8); // cached mask
        pipeline.ProcessAvailable();

        Assert.Equal([0b11UL, 0b01UL, 0UL, 0b11UL], sink.Messages.Select(m => m.Mask));
        Assert.Equal(4, pipeline.ProcessedCount);
        Assert.Equal(4, pipeline.Window.Count);
        Assert.Equal(4, pipeline.Tree.GetSubtreeCount(pipeline.Tree.GetRoot(0)));
        Assert.Equal(1, sink.Batches);

        producer.Subscriptions = producer.Subscriptions.With(["z"]);
        producer.TryWrite("a/b/c", 0, false, [], "5"u8);
        producer.TryWrite("z", 0, false, [], "6"u8);
        pipeline.ProcessAvailable();
        Assert.Equal([0UL, 1UL], sink.Messages.Skip(4).Select(m => m.Mask));
    }

    [Fact]
    public void ClearMessages_removes_node_and_optionally_descendants()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        IngestProducer producer = pipeline.AddConnection("c");
        producer.TryWrite("a", 0, false, [], "1"u8);
        producer.TryWrite("a/b", 0, false, [], "2"u8);
        producer.TryWrite("a/b", 0, false, [], "3"u8);
        producer.TryWrite("a/b/c", 0, false, [], "4"u8);
        pipeline.ProcessAvailable();
        TopicTree tree = pipeline.Tree;
        int a = tree.Find(0, "a");
        int b = tree.Find(0, "a/b");
        int c = tree.Find(0, "a/b/c");

        tree.DrainChanges([]);
        pipeline.ClearMessages(b, includeDescendants: false);
        List<int> changed = [];
        tree.DrainChanges(changed);
        Assert.Equal([b, a, tree.GetRoot(0)], changed);
        Assert.Equal(0, tree.GetOwnCount(b));
        Assert.Equal(1, tree.GetSubtreeCount(b));
        Assert.Equal(2, tree.GetSubtreeCount(a));
        Assert.Equal(0, pipeline.Window.GetTopicCount(b));
        Assert.Equal(2, pipeline.Window.Count);
        Assert.Equal(0, tree.GetPreview(b).Length);

        pipeline.ClearMessages(a, includeDescendants: true);
        Assert.Equal(0, tree.GetSubtreeCount(a));
        Assert.Equal(0, tree.GetSubtreeCount(tree.GetRoot(0)));
        Assert.Equal(0, tree.GetOwnCount(c));
        Assert.Equal(0, tree.TopicCount);
        Assert.Equal(0, pipeline.Window.Count);
    }

    [Fact]
    public void Processes_multiple_connections_in_batches()
    {
        using IngestPipeline pipeline = new IngestPipeline(new IngestPipelineOptions { MaxBatchSize = 2 });
        CollectingSink sink = new CollectingSink();
        pipeline.AddSink(sink);
        IngestProducer p1 = pipeline.AddConnection("one");
        IngestProducer p2 = pipeline.AddConnection("two");
        for (int i = 0; i < 3; i++)
        {
            p1.TryWrite("t", 0, false, [], "1"u8);
            p2.TryWrite("t", 0, false, [], "2"u8);
        }

        Assert.Equal(6, pipeline.ProcessAvailable());
        Assert.Equal(4, sink.Batches);
        Assert.Equal(3, sink.Messages.Count(m => m.Connection == 1));
        Assert.NotEqual(pipeline.Tree.Find(0, "t"), pipeline.Tree.Find(1, "t"));
    }

    [Fact]
    public void Without_sinks_only_tree_and_window_are_updated()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        IngestProducer producer = pipeline.AddConnection("c");
        producer.TryWrite("t", 0, false, [], "1"u8);
        Assert.Equal(1, pipeline.ProcessAvailable());
        Assert.Equal(0, pipeline.ProcessAvailable());
        Assert.Equal(1, pipeline.Window.Count);
    }

    [Fact]
    public async Task Lifecycle_rules()
    {
        IngestPipeline pipeline = new IngestPipeline();
        Assert.False(pipeline.IsRunning);
        Assert.Throws<ArgumentNullException>(() => pipeline.AddConnection(null!));
        Assert.Throws<ArgumentNullException>(() => pipeline.AddSink(null!));
        await Assert.ThrowsAsync<ArgumentNullException>(() => pipeline.RemoveSinkAsync(null!));
        Assert.Same(TimeProvider.System, pipeline.TimeProvider);
        Assert.False(pipeline.SyncRoot.IsHeldByCurrentThread);
        pipeline.Start();
        Assert.True(pipeline.IsRunning);
        Assert.Throws<InvalidOperationException>(() => pipeline.Start());
        Assert.Throws<InvalidOperationException>(() => pipeline.ProcessAvailable());
        pipeline.Dispose();
        pipeline.Stop(); // idempotent
        Assert.False(pipeline.IsRunning);
        Assert.Throws<ObjectDisposedException>(() => pipeline.Start());
        Assert.Throws<ObjectDisposedException>(() => pipeline.AddSink(new CollectingSink()));
    }

    [Fact]
    public async Task Removing_sinks_completes_them()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        CollectingSink unknown = new CollectingSink();
        await pipeline.RemoveSinkAsync(unknown);
        Assert.Equal(0, unknown.Completed);

        CollectingSink inline = new CollectingSink();
        pipeline.AddSink(inline);
        await pipeline.RemoveSinkAsync(inline);
        Assert.Equal(1, inline.Completed);

        CollectingSink threaded = new CollectingSink();
        CollectingSink kept = new CollectingSink();
        pipeline.AddSink(threaded);
        pipeline.AddSink(kept);
        IngestProducer producer = pipeline.AddConnection("c");
        pipeline.Start();
        producer.TryWrite("t", 0, false, [], "1"u8);
        await pipeline.RemoveSinkAsync(threaded).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, threaded.Completed);
        Assert.NotEqual(Environment.CurrentManagedThreadId, threaded.CompletedOnThread);

        pipeline.Stop();
        Assert.Equal(1, kept.Completed);
        Assert.Single(kept.Messages);
        await pipeline.RemoveSinkAsync(kept); // already detached by stop
        Assert.Equal(1, kept.Completed);
    }

    [Fact]
    public async Task Stop_refuses_to_deadlock()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        lock (pipeline.SyncRoot)
        {
            Assert.Throws<InvalidOperationException>(pipeline.Stop);
        }

        TaskCompletionSource<Exception?> fromConsumer = new TaskCompletionSource<Exception?>();
        pipeline.OnBatchForTesting = () =>
        {
            try
            {
                pipeline.Stop();
                fromConsumer.TrySetResult(null);
            }
            catch (InvalidOperationException ex)
            {
                fromConsumer.TrySetResult(ex);
            }
        };
        IngestProducer producer = pipeline.AddConnection("c");
        pipeline.Start();
        producer.TryWrite("t", 0, false, [], "1"u8);
        Assert.IsType<InvalidOperationException>(await fromConsumer.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(pipeline.IsRunning);
    }

    [Fact]
    public void Stop_without_thread_processes_queue_and_completes_sinks()
    {
        IngestPipeline pipeline = new IngestPipeline();
        CollectingSink sink = new CollectingSink();
        pipeline.AddSink(sink);
        IngestProducer producer = pipeline.AddConnection("c");
        producer.TryWrite("t", 0, false, [], "1"u8);
        pipeline.Stop();
        Assert.Single(sink.Messages);
        Assert.Equal(1, sink.Completed);
        pipeline.Dispose();
    }

    [Fact]
    public async Task Consumer_thread_wakes_up_for_new_data()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        IngestProducer producer = pipeline.AddConnection("c");
        pipeline.Start();
        for (int round = 0; round < 5; round++)
        {
            await Task.Delay(50); // let the consumer go to sleep
            producer.TryWrite("t", 0, false, [], "x"u8);
            DateTime deadline = DateTime.UtcNow.AddSeconds(5);
            while (pipeline.ProcessedCount < round + 1 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(1);
            }

            Assert.Equal(round + 1, pipeline.ProcessedCount);
        }
    }

    [Fact]
    public void Concurrent_producers_deliver_everything()
    {
        using IngestPipeline pipeline = new IngestPipeline(new IngestPipelineOptions { IngestBufferBytes = 64 * 1024, IngestQueueEntries = 256 });
        CollectingSink sink = new CollectingSink();
        pipeline.AddSink(sink);
        IngestProducer[] producers = Enumerable.Range(0, 3).Select(i => pipeline.AddConnection($"c{i}")).ToArray();
        pipeline.Start();
        Parallel.ForEach(producers, p =>
        {
            for (int i = 0; i < 20_000; i++)
            {
                p.TryWrite($"t/{i % 100}", 0, false, [], new byte[100]);
            }
        });
        pipeline.Stop();
        Assert.Equal(60_000, sink.Messages.Count);
        Assert.Equal(60_000, pipeline.ProcessedCount);
        Assert.All(producers, p => Assert.Equal(0, p.DroppedCount));
    }
}
