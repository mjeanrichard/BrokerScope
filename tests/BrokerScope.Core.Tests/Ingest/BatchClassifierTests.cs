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
        using var pipeline = new IngestPipeline(new IngestPipelineOptions { ClassifierThreads = 0 });
        var producer = pipeline.AddConnection("c");
        byte[][] payloads = [TestUtil.Utf8("{\"a\":1}"), TestUtil.Utf8("text"), [0xFF, 0x01], TestUtil.Utf8("[1,2]"), []];
        for (var i = 0; i < count; i++)
        {
            Assert.True(producer.TryWrite("t", 0, false, [], payloads[i % payloads.Length]));
        }

        using var classifier = new BatchClassifier(workers);
        Assert.Equal(workers, classifier.WorkerCount);
        var output = new PayloadKind[count];
        for (var round = 0; round < 3; round++)
        {
            Array.Clear(output);
            classifier.Begin(producer, count, output);
            classifier.End();
            for (var i = 0; i < count; i++)
            {
                Assert.Equal(PayloadClassifier.Classify(payloads[i % payloads.Length]), output[i]);
            }
        }

        classifier.Dispose();
        classifier.Dispose(); // idempotent
    }

    [Fact]
    public void Negative_option_is_rejected() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new IngestPipeline(new IngestPipelineOptions { ClassifierThreads = -1 }));
}
