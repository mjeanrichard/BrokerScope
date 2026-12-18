using BrokerScope.Core.Ingest;
using BrokerScope.Core.Messages;

namespace BrokerScope.Core.Tests.Ingest;

public class BatchClassifierTests
{
    [Theory]
    [InlineData(0, 1000)]
    [InlineData(3, 1000)]
    [InlineData(3, BatchClassifier.ParallelThreshold - 1)]
    public void Classifies_like_the_single_message_classifier(int workers, int count)
    {
        using IngestPipeline pipeline = new IngestPipeline(new IngestPipelineOptions { ClassifierThreads = 0 });
        IngestProducer producer = pipeline.AddConnection("c");
        byte[][] payloads = [TestUtil.Utf8("{\"a\":1}"), TestUtil.Utf8("text"), [0xFF, 0x01], TestUtil.Utf8("[1,2]"), []];
        for (int i = 0; i < count; i++)
        {
            Assert.True(producer.TryWrite("t", 0, false, [], payloads[i % payloads.Length]));
        }

        using BatchClassifier classifier = new BatchClassifier(workers);
        Assert.Equal(workers, classifier.WorkerCount);
        PayloadKind[] output = new PayloadKind[count];
        for (int round = 0; round < 3; round++)
        {
            Array.Clear(output);
            classifier.Begin(producer, count, output);
            classifier.End();
            for (int i = 0; i < count; i++)
            {
                Assert.Equal(PayloadClassifier.Classify(payloads[i % payloads.Length]), output[i]);
            }
        }

        classifier.Dispose();
        classifier.Dispose(); // idempotent
    }

    [Fact]
    public void Worker_exceptions_are_rethrown_by_end_and_the_classifier_stays_usable()
    {
        using IngestPipeline pipeline = new IngestPipeline(new IngestPipelineOptions { ClassifierThreads = 0 });
        IngestProducer producer = pipeline.AddConnection("c");
        for (int i = 0; i < 1000; i++)
        {
            producer.TryWrite("t", 0, false, [], "x"u8);
        }

        using BatchClassifier classifier = new BatchClassifier(2);
        PayloadKind[] output = new PayloadKind[1000];
        classifier.Begin(null!, 1000, output); // every thread fails on the missing producer
        InvalidOperationException error = Assert.Throws<InvalidOperationException>(classifier.End);
        Assert.IsType<NullReferenceException>(error.InnerException);

        output.AsSpan().Fill(PayloadKind.Binary);
        classifier.Begin(producer, 1000, output);
        classifier.End();
        Assert.All(output, k => Assert.Equal(PayloadKind.Text, k));
    }

    [Fact]
    public void Negative_option_is_rejected() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new IngestPipeline(new IngestPipelineOptions { ClassifierThreads = -1 }));
}
