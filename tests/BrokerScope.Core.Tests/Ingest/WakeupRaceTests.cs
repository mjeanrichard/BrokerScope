using BrokerScope.Core.Ingest;

namespace BrokerScope.Core.Tests.Ingest;

/// <summary>
/// Events that arrive between announcing a wait and checking whether to wait
/// must not be missed. The test hooks run inside that window.
/// </summary>
public class WakeupRaceTests
{
    private static readonly TimeSpan s_timeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Consumer_does_not_sleep_when_data_arrives_before_the_check()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        IngestProducer producer = pipeline.AddConnection("c");
        int fired = 0;
        pipeline.OnWaitForTesting = () =>
        {
            if (Interlocked.Exchange(ref fired, 1) == 0)
            {
                producer.TryWrite("t", 0, false, [], "1"u8);
            }
        };
        pipeline.Start();
        await WaitUntil(() => pipeline.ProcessedCount == 1);
    }

    [Fact]
    public async Task Consumer_does_not_sleep_when_stop_is_requested_before_the_check()
    {
        IngestPipeline pipeline = new IngestPipeline();
        CollectingSink sink = new CollectingSink();
        pipeline.AddSink(sink);
        TaskCompletionSource entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        pipeline.OnWaitForTesting = () =>
        {
            entered.TrySetResult();
            Assert.True(SpinWait.SpinUntil(() => !pipeline.IsRunning, s_timeout));
        };
        pipeline.Start();
        await entered.Task.WaitAsync(s_timeout);
        await Task.Run(pipeline.Dispose).WaitAsync(s_timeout);
        Assert.Equal(1, sink.Completed);
        Assert.Null(pipeline.Error);
    }

    [Fact]
    public async Task Consumer_does_not_sleep_when_a_removal_is_queued_before_the_check()
    {
        using IngestPipeline pipeline = new IngestPipeline();
        CollectingSink sink = new CollectingSink();
        pipeline.AddSink(sink);
        TaskCompletionSource<Task> removal = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        pipeline.OnWaitForTesting = () =>
        {
            if (!removal.Task.IsCompleted)
            {
                removal.SetResult(pipeline.RemoveSinkAsync(sink));
            }
        };
        pipeline.Start();
        await (await removal.Task.WaitAsync(s_timeout)).WaitAsync(s_timeout);
        Assert.Equal(1, sink.Completed);
    }

    [Fact]
    public void Producer_does_not_wait_when_space_is_freed_before_the_check()
    {
        using IngestPipeline pipeline = Full(out IngestProducer producer);
        producer.OnWaitForSpaceForTesting = () => pipeline.ProcessAvailable();
        Assert.True(producer.TryWrite("t", 0, false, [], "3"u8));
        Assert.Equal(0, producer.DroppedCount);
    }

    [Fact]
    public void Producer_does_not_wait_when_the_pipeline_stops_accepting_before_the_check()
    {
        using IngestPipeline pipeline = Full(out IngestProducer producer);
        pipeline.OnBatchForTesting = () => throw new InvalidOperationException("boom"); // fails before freeing space
        producer.OnWaitForSpaceForTesting = () =>
        {
            if (pipeline.Error is null)
            {
                pipeline.Start();
                Assert.True(SpinWait.SpinUntil(() => !pipeline.IsAccepting, s_timeout));
            }
        };
        Assert.False(producer.TryWrite("t", 0, false, [], "3"u8));
        Assert.Equal(1, producer.DroppedCount);
        Assert.IsType<InvalidOperationException>(pipeline.Error);
    }

    /// <summary>A stopped pipeline in Block mode whose only producer's queue is full.</summary>
    private static IngestPipeline Full(out IngestProducer producer)
    {
        IngestPipeline pipeline = new IngestPipeline(new IngestPipelineOptions { IngestQueueEntries = 2, Backpressure = BackpressureMode.Block });
        producer = pipeline.AddConnection("c");
        Assert.True(producer.TryWrite("t", 0, false, [], "1"u8));
        Assert.True(producer.TryWrite("t", 0, false, [], "2"u8));
        return pipeline;
    }

    private static async Task WaitUntil(Func<bool> condition)
    {
        DateTime deadline = DateTime.UtcNow + s_timeout;
        while (!condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(1);
        }

        Assert.True(condition());
    }
}
