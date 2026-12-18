using BrokerScope.Core.Ingest;
using BrokerScope.Core.Recording;

namespace BrokerScope.Core.Tests.Ingest;

internal sealed class ThrowingSink : IRecordingSink
{
    public Action? OnWrite { get; set; }

    public Action? OnEndBatch { get; set; }

    public Action? OnComplete { get; set; }

    public int Writes { get; private set; }

    public int Completed { get; private set; }

    public void Write(in RecordedMessage message)
    {
        Writes++;
        OnWrite?.Invoke();
    }

    public void EndBatch() => OnEndBatch?.Invoke();

    public void Complete()
    {
        Completed++;
        OnComplete?.Invoke();
    }
}

public class PipelineFaultTests
{
    private static async Task WaitUntil(Func<bool> condition)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(5);
        while (!condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(1);
        }

        Assert.True(condition());
    }

    [Fact]
    public void Sink_failing_in_write_is_detached_and_completed()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        ThrowingSink bad = new ThrowingSink { OnWrite = () => throw new InvalidOperationException("write") };
        CollectingSink good = new CollectingSink();
        pipeline.AddSink(bad);
        pipeline.AddSink(good);
        IngestProducer producer = pipeline.AddConnection("c");
        for (int i = 0; i < 3; i++)
        {
            producer.TryWrite("t", 0, false, [], "x"u8);
        }

        pipeline.ProcessAvailable();
        Assert.Equal(1, bad.Writes);
        Assert.Equal(1, bad.Completed);
        Assert.Equal(3, good.Messages.Count);
        Assert.Equal(1, good.Batches);

        producer.TryWrite("t", 0, false, [], "x"u8);
        pipeline.ProcessAvailable();
        Assert.Equal(1, bad.Writes);
        Assert.Equal(4, good.Messages.Count);
    }

    [Fact]
    public void Sink_failing_in_end_batch_or_complete_is_detached()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        ThrowingSink bad = new ThrowingSink
        {
            OnEndBatch = () => throw new InvalidOperationException("flush"),
            OnComplete = () => throw new InvalidOperationException("close"),
        };
        CollectingSink good = new CollectingSink();
        pipeline.AddSink(bad);
        pipeline.AddSink(good);
        IngestProducer producer = pipeline.AddConnection("c");
        producer.TryWrite("t", 0, false, [], "x"u8);
        pipeline.ProcessAvailable();
        producer.TryWrite("t", 0, false, [], "x"u8);
        pipeline.ProcessAvailable();
        Assert.Equal(1, bad.Writes);
        Assert.Equal(1, bad.Completed);
        Assert.Equal(2, good.Messages.Count);
    }

    [Fact]
    public async Task Sink_removed_during_its_failing_write_is_completed_once()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        ThrowingSink sink = new ThrowingSink();
        Task? removal = null;
        sink.OnWrite = () =>
        {
            removal = pipeline.RemoveSinkAsync(sink);
            throw new InvalidOperationException("write");
        };
        pipeline.AddSink(sink);
        IngestProducer producer = pipeline.AddConnection("c");
        pipeline.Start();
        producer.TryWrite("t", 0, false, [], "x"u8);
        await WaitUntil(() => removal is not null);
        await removal!.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, sink.Completed);
    }

    [Fact]
    public async Task Failing_complete_faults_the_removal_and_does_not_stop_others()
    {
        IngestPipeline pipeline = new IngestPipeline();
        ThrowingSink removed = new ThrowingSink { OnComplete = () => throw new InvalidOperationException("close") };
        ThrowingSink failingOnStop = new ThrowingSink { OnComplete = () => throw new InvalidOperationException("close") };
        CollectingSink good = new CollectingSink();
        pipeline.AddSink(removed);
        pipeline.AddSink(failingOnStop);
        pipeline.AddSink(good);
        pipeline.Start();

        InvalidOperationException error = await Assert.ThrowsAsync<InvalidOperationException>(() => pipeline.RemoveSinkAsync(removed).WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal("close", error.Message);

        pipeline.Dispose();
        Assert.Equal(1, failingOnStop.Completed);
        Assert.Equal(1, good.Completed);
    }

    [Fact]
    public async Task Fatal_error_stops_the_pipeline_and_completes_sinks()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        CollectingSink sink = new CollectingSink();
        pipeline.AddSink(sink);
        IngestProducer producer = pipeline.AddConnection("c");
        pipeline.OnBatchForTesting = () => throw new InvalidOperationException("boom");
        pipeline.Start();
        Assert.True(pipeline.IsRunning);
        producer.TryWrite("t", 0, false, [], "x"u8);

        await WaitUntil(() => !pipeline.IsRunning);
        await WaitUntil(() => sink.Completed == 1);
        Assert.Equal("boom", pipeline.Error!.Message);
        Assert.False(producer.TryWrite("t", 0, false, [], "x"u8));
        InvalidOperationException addError = Assert.Throws<InvalidOperationException>(() => pipeline.AddSink(new CollectingSink()));
        Assert.Same(pipeline.Error, addError.InnerException);
        await pipeline.RemoveSinkAsync(sink); // already detached
        pipeline.Stop();
        Assert.Equal(1, sink.Completed);
    }
}
