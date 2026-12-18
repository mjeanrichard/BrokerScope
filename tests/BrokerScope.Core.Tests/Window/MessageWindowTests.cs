using BrokerScope.Core.Window;

namespace BrokerScope.Core.Tests.Window;

public class MessageWindowTests
{
    private static List<(int Topic, long Seq, string Payload)> All(MessageWindow window)
    {
        List<(int, long, string)> list = new List<(int, long, string)>();
        foreach (MessageView m in window.GetAllMessages())
        {
            list.Add((m.TopicId, m.Sequence, System.Text.Encoding.UTF8.GetString(m.Payload)));
        }

        return list;
    }

    private static List<string> Topic(MessageWindow window, int topic)
    {
        List<string> list = new List<string>();
        foreach (MessageView m in window.GetTopicMessages(topic))
        {
            list.Add(System.Text.Encoding.UTF8.GetString(m.Payload));
        }

        return list;
    }

    [Fact]
    public void Enumerates_all_messages_newest_first()
    {
        MessageWindow window = new MessageWindow();
        Assert.False(window.GetAllMessagesNewestFirst().MoveNext());
        window.Add(1, 0, 0, false, [], "a"u8);
        window.Add(2, 0, 0, false, [], "b"u8);
        window.Add(1, 0, 0, false, [], "c"u8);
        List<long> sequences = new List<long>();
        foreach (MessageView m in window.GetAllMessagesNewestFirst())
        {
            sequences.Add(m.Sequence);
        }

        Assert.Equal(new long[] { 2, 1, 0 }, sequences);
    }

    [Fact]
    public void Validates_arguments()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new MessageWindow(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new MessageWindow(1, 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new MessageWindow().Add(-1, 0, 0, false, [], []));
    }

    [Fact]
    public void Reserved_memory_stays_near_the_cap_when_payload_sizes_shift()
    {
        const long cap = 8L * 1024 * 1024;
        MessageWindow window = new MessageWindow(perTopicLimit: 1_000_000, memoryCapBytes: cap);
        int topic = 0;
        foreach (int size in new[] { 200, 1000, 3000, 9000, 30_000, 500 })
        {
            byte[] payload = new byte[size];
            for (int i = 0; i < 4 * cap / size; i++)
            {
                window.Add(topic++ % 1000, i, 0, false, [], payload);
            }

            Assert.True(window.UsedBytes <= cap);
            Assert.InRange(window.ReservedPayloadBytes, 0, cap + (8L * 1024 * 1024)); // cap + retained/partial slabs
        }
    }

    [Fact]
    public void Stores_messages_with_metadata()
    {
        MessageWindow window = new MessageWindow();
        long seq = window.Add(3, 42, 2, true, [9, 9], "p"u8);
        Assert.Equal(0, seq);
        Assert.True(window.TryGetLatest(3, out MessageView m));
        Assert.Equal(3, m.TopicId);
        Assert.Equal(42, m.TimestampTicks);
        Assert.Equal(2, m.Qos);
        Assert.True(m.Retain);
        Assert.Equal(new byte[] { 9, 9 }, m.Properties.ToArray());
        Assert.Equal("p"u8.ToArray(), m.Payload.ToArray());
        Assert.Equal(1, window.Count);
        Assert.True(window.UsedBytes > MessageWindow.SlotOverheadBytes);
        Assert.True(window.ReservedPayloadBytes > 0);

        Assert.False(window.TryGetLatest(0, out _));
        Assert.False(window.TryGetLatest(100_000, out _));
        Assert.Equal(0, window.GetTopicCount(100_000));
        Assert.Empty(Topic(window, 100_000));
    }

    [Fact]
    public void Per_topic_limit_evicts_oldest_of_that_topic()
    {
        MessageWindow window = new MessageWindow(perTopicLimit: 2);
        window.Add(0, 0, 0, false, [], "a1"u8);
        window.Add(1, 0, 0, false, [], "b1"u8);
        window.Add(0, 0, 0, false, [], "a2"u8);
        window.Add(0, 0, 0, false, [], "a3"u8); // evicts a1 (global head)
        window.Add(1, 0, 0, false, [], "b2"u8);
        window.Add(1, 0, 0, false, [], "b3"u8); // evicts b1 (middle of global list)

        Assert.Equal(["a2", "a3"], Topic(window, 0));
        Assert.Equal(["b2", "b3"], Topic(window, 1));
        Assert.Equal(["a2", "a3", "b2", "b3"], All(window).Select(x => x.Payload));
        Assert.Equal(2, window.EvictedCount);
        Assert.Equal(4, window.Count);
        Assert.True(window.TryGetLatest(1, out MessageView latest));
        Assert.Equal("b3"u8.ToArray(), latest.Payload.ToArray());
    }

    [Fact]
    public void Memory_cap_evicts_globally_oldest_first()
    {
        byte[] payload = new byte[1000];
        int perMessage = 1024 + MessageWindow.SlotOverheadBytes;
        MessageWindow window = new MessageWindow(perTopicLimit: 100, memoryCapBytes: perMessage * 3);
        window.Add(0, 0, 0, false, [], payload);
        window.Add(1, 0, 0, false, [], payload);
        window.Add(2, 0, 0, false, [], payload);
        Assert.Equal(3, window.Count);
        window.Add(3, 0, 0, false, [], payload);
        Assert.Equal(3, window.Count);
        Assert.Equal(0, window.GetTopicCount(0));
        Assert.Equal([1, 2, 3], All(window).Select(x => x.Topic));
        Assert.True(window.UsedBytes <= window.MemoryCapBytes);
    }

    [Fact]
    public void Oversized_message_is_kept_alone()
    {
        MessageWindow window = new MessageWindow(perTopicLimit: 10, memoryCapBytes: 100);
        window.Add(0, 0, 0, false, [], new byte[10]);
        window.Add(1, 0, 0, false, [], new byte[500]);
        Assert.Equal(1, window.Count);
        Assert.Equal(1, window.GetTopicCount(1));
    }

    [Fact]
    public void Clear_empties_and_slots_are_reused()
    {
        MessageWindow window = new MessageWindow(perTopicLimit: 1);
        window.Add(0, 0, 0, false, [], "x"u8);
        window.Add(1, 0, 0, false, [], "y"u8);
        window.Clear();
        Assert.Equal(0, window.Count);
        Assert.Equal(0, window.EvictedCount);
        Assert.Empty(All(window));
        window.Add(0, 0, 0, false, [], "z"u8);
        Assert.Equal(["z"], Topic(window, 0));
        window.PerTopicLimit = 5;
        window.MemoryCapBytes = 1 << 20;
        Assert.Equal(5, window.PerTopicLimit);
        Assert.Equal(1 << 20, window.MemoryCapBytes);
    }

    [Fact]
    public void Steady_state_add_allocates_nothing()
    {
        MessageWindow window = new MessageWindow(perTopicLimit: 10, memoryCapBytes: 1 << 20);
        byte[] payload = new byte[300];
        byte[] props = new byte[20];
        for (int i = 0; i < 5000; i++)
        {
            window.Add(i % 50, i, 0, false, props, payload);
        }

        long bytes = TestUtil.Allocated(() =>
        {
            for (int i = 0; i < 1000; i++)
            {
                window.Add(i % 50, i, 0, false, props, payload);
            }

            foreach (MessageView m in window.GetTopicMessages(3))
            {
                _ = m.Payload.Length;
            }
        });
        Assert.Equal(0, bytes);
    }
}
