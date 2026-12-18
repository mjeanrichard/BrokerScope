using System.Text;
using BrokerScope.Core.Messages;
using BrokerScope.Core.Recording;
using BrokerScope.Core.Topics;

namespace BrokerScope.Core.Tests;

internal sealed class TempDir : IDisposable
{
    public TempDir()
    {
        Path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "brokerscope-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path);
    }

    public string Path { get; }

    public string Combine(params string[] parts) => System.IO.Path.Combine([Path, .. parts]);

    public void Dispose()
    {
        try
        {
            Directory.Delete(Path, recursive: true);
        }
        catch (IOException)
        {
        }
    }
}

internal static class TestUtil
{
    public static readonly long Ticks = new DateTime(2026, 12, 17, 10, 15, 30, DateTimeKind.Utc).Ticks + 1234567;

    public static byte[] Utf8(string s) => Encoding.UTF8.GetBytes(s);

    public static RecordedMessage Message(
        string topic,
        byte[] payload,
        int topicId = 0,
        byte[]? properties = null,
        ulong mask = 0,
        SubscriptionSet? subscriptions = null,
        int connectionIndex = 0,
        string connection = "conn",
        long ticks = 0,
        byte qos = 1,
        bool retain = false) =>
        new(
            connectionIndex,
            connection,
            topic,
            topicId,
            ticks == 0 ? Ticks : ticks,
            qos,
            retain,
            properties ?? [],
            payload,
            mask,
            subscriptions ?? SubscriptionSet.Empty,
            PayloadClassifier.Classify(payload));

    /// <summary>
    /// Bytes allocated on this thread while running <paramref name="action"/>:
    /// minimum of three runs after a warm-up. Steady-state allocations show up in
    /// every run, one-off ones (e.g. a runtime buffer pool refilled after a GC
    /// trimmed it) do not.
    /// </summary>
    public static long Allocated(Action action)
    {
        action(); // warm-up
        long min = long.MaxValue;
        for (int run = 0; run < 3; run++)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            action();
            min = Math.Min(min, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return min;
    }
}
