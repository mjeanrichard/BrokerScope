using System.Runtime.CompilerServices;
using BrokerScope.Core.Memory;

namespace BrokerScope.Core.Window;

/// <summary>
/// Recent messages kept in memory for the UI: at most <see cref="PerTopicLimit"/>
/// per topic, and at most <see cref="MemoryCapBytes"/> overall. When the cap is
/// reached the globally oldest messages are evicted first.
/// Messages live in struct slots linked into a global arrival-order list and a
/// per-topic list; payloads live in a <see cref="PayloadArena"/>. Steady-state
/// adds allocate nothing. Not thread-safe; the pipeline serializes access.
/// </summary>
public sealed class MessageWindow
{
    /// <summary>Estimated bookkeeping bytes per message (slot) counted against the cap.</summary>
    public static readonly int SlotOverheadBytes = Unsafe.SizeOf<Slot>();

    private const int Nil = -1;

    private readonly PayloadArena _arena = new();
    private readonly ChunkedArray<Slot> _slots = new();
    private readonly ChunkedArray<TopicState> _topics = new();
    private int _slotHighWater;
    private int _freeSlot = Nil;
    private int _head = Nil;
    private int _tail = Nil;
    private long _nextSequence;

    public MessageWindow(int perTopicLimit = 50, long memoryCapBytes = 256L * 1024 * 1024)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(perTopicLimit, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(memoryCapBytes, 1);
        PerTopicLimit = perTopicLimit;
        MemoryCapBytes = memoryCapBytes;
    }

    public int PerTopicLimit { get; set; }

    public long MemoryCapBytes { get; set; }

    public int Count { get; private set; }

    /// <summary>Bytes counted against the cap: payload blocks plus slot overhead.</summary>
    public long UsedBytes => _arena.AllocatedBytes + ((long)Count * SlotOverheadBytes);

    /// <summary>Bytes reserved from the GC for payloads (includes free pooled blocks).</summary>
    public long ReservedPayloadBytes => _arena.ReservedBytes;

    /// <summary>Messages evicted so far (per-topic limit or memory cap).</summary>
    public long EvictedCount { get; private set; }

    /// <summary>Adds a message; evicts as needed. Returns its sequence number.</summary>
    public long Add(int topicId, long timestampTicks, byte qos, bool retain, ReadOnlySpan<byte> properties, ReadOnlySpan<byte> payload)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(topicId);
        int length = properties.Length + payload.Length;
        PayloadHandle handle = _arena.Allocate(length);
        Span<byte> block = _arena.GetSpan(handle, length);
        properties.CopyTo(block);
        payload.CopyTo(block[properties.Length..]);

        int index = AllocateSlot();
        ref Slot slot = ref _slots[index];
        slot.Handle = handle;
        slot.Timestamp = timestampTicks;
        slot.Sequence = _nextSequence++;
        slot.TopicId = topicId;
        slot.PropertiesLength = properties.Length;
        slot.PayloadLength = payload.Length;
        slot.Qos = qos;
        slot.Retain = retain;
        slot.NextInTopic = Nil;
        slot.Next = Nil;
        slot.Prev = _tail;

        if (_tail != Nil)
        {
            _slots[_tail].Next = index;
        }
        else
        {
            _head = index;
        }

        _tail = index;

        _topics.EnsureCapacity(topicId + 1);
        ref TopicState topic = ref _topics[topicId];
        if (topic.Count == 0)
        {
            topic.Head = index;
        }
        else
        {
            _slots[topic.Tail].NextInTopic = index;
        }

        topic.Tail = index;
        topic.Count++;
        Count++;

        while (topic.Count > PerTopicLimit)
        {
            RemoveOldestOfTopic(topicId);
        }

        while (UsedBytes > MemoryCapBytes && _head != index)
        {
            RemoveOldestOfTopic(_slots[_head].TopicId);
        }

        return slot.Sequence;
    }

    public int GetTopicCount(int topicId) =>
        topicId < _topics.Capacity ? _topics[topicId].Count : 0;

    /// <summary>Messages of one topic, oldest first.</summary>
    public TopicEnumerator GetTopicMessages(int topicId) =>
        new(this, GetTopicCount(topicId) == 0 ? Nil : _topics[topicId].Head, Order.TopicOldestFirst);

    /// <summary>All messages in arrival order, oldest first.</summary>
    public TopicEnumerator GetAllMessages() => new(this, _head, Order.OldestFirst);

    /// <summary>All messages, newest first (stop early to read only recent ones).</summary>
    public TopicEnumerator GetAllMessagesNewestFirst() => new(this, _tail, Order.NewestFirst);

    /// <summary>Newest message of a topic, if still in the window.</summary>
    public bool TryGetLatest(int topicId, out MessageView message)
    {
        if (GetTopicCount(topicId) == 0)
        {
            message = default;
            return false;
        }

        message = CreateView(_topics[topicId].Tail);
        return true;
    }

    /// <summary>Removes all messages (keeps pooled memory for reuse).</summary>
    public void Clear()
    {
        long evicted = EvictedCount;
        while (_head != Nil)
        {
            RemoveOldestOfTopic(_slots[_head].TopicId);
        }

        EvictedCount = evicted;
    }

    /// <summary>Removes all messages of one topic (not counted as evictions).</summary>
    public void ClearTopic(int topicId)
    {
        long evicted = EvictedCount;
        while (GetTopicCount(topicId) > 0)
        {
            RemoveOldestOfTopic(topicId);
        }

        EvictedCount = evicted;
    }

    private MessageView CreateView(int index)
    {
        ref Slot slot = ref _slots[index];
        Span<byte> block = _arena.GetSpan(slot.Handle, slot.PropertiesLength + slot.PayloadLength);
        return new MessageView(
            slot.TopicId,
            slot.Sequence,
            slot.Timestamp,
            slot.Qos,
            slot.Retain,
            block[..slot.PropertiesLength],
            block[slot.PropertiesLength..]);
    }

    private int AllocateSlot()
    {
        if (_freeSlot != Nil)
        {
            int index = _freeSlot;
            _freeSlot = _slots[index].Next;
            return index;
        }

        _slots.EnsureCapacity(_slotHighWater + 1);
        return _slotHighWater++;
    }

    /// <summary>
    /// Removes the oldest message of a topic. The globally oldest message is always
    /// the oldest of its topic, so this also serves global eviction.
    /// </summary>
    private void RemoveOldestOfTopic(int topicId)
    {
        ref TopicState topic = ref _topics[topicId];
        int index = topic.Head;
        ref Slot slot = ref _slots[index];

        topic.Head = slot.NextInTopic;
        topic.Count--;

        if (slot.Prev != Nil)
        {
            _slots[slot.Prev].Next = slot.Next;
        }
        else
        {
            _head = slot.Next;
        }

        if (slot.Next != Nil)
        {
            _slots[slot.Next].Prev = slot.Prev;
        }
        else
        {
            _tail = slot.Prev;
        }

        _arena.Free(slot.Handle);
        slot.Next = _freeSlot;
        _freeSlot = index;
        Count--;
        EvictedCount++;
    }

    /// <summary>Allocation-free enumerator over window messages.</summary>
    public ref struct TopicEnumerator
    {
        private readonly MessageWindow _window;
        private readonly Order _order;
        private int _next;

        internal TopicEnumerator(MessageWindow window, int start, Order order)
        {
            _window = window;
            _next = start;
            _order = order;
            Current = default;
        }

        public MessageView Current { get; private set; }

        public readonly TopicEnumerator GetEnumerator() => this;

        public bool MoveNext()
        {
            if (_next == Nil)
            {
                return false;
            }

            Current = _window.CreateView(_next);
            ref Slot slot = ref _window._slots[_next];
            _next = _order switch
            {
                Order.TopicOldestFirst => slot.NextInTopic,
                Order.OldestFirst => slot.Next,
                _ => slot.Prev,
            };
            return true;
        }
    }

    internal enum Order
    {
        TopicOldestFirst,
        OldestFirst,
        NewestFirst,
    }

    private struct Slot
    {
        public PayloadHandle Handle;
        public long Timestamp;
        public long Sequence;
        public int TopicId;
        public int PropertiesLength;
        public int PayloadLength;
        public int Prev;
        public int Next;
        public int NextInTopic;
        public byte Qos;
        public bool Retain;
    }

    private struct TopicState
    {
        public int Head;
        public int Tail;
        public int Count;
    }
}

/// <summary>A message in the window. Spans are valid until the window is next modified.</summary>
public readonly ref struct MessageView(
    int topicId,
    long sequence,
    long timestampTicks,
    byte qos,
    bool retain,
    ReadOnlySpan<byte> properties,
    ReadOnlySpan<byte> payload)
{
    public int TopicId { get; } = topicId;

    /// <summary>Monotonic arrival sequence (orders messages across topics).</summary>
    public long Sequence { get; } = sequence;

    public long TimestampTicks { get; } = timestampTicks;

    public byte Qos { get; } = qos;

    public bool Retain { get; } = retain;

    /// <summary>MQTT 5 properties blob (see <see cref="Messages.MessagePropertyReader"/>).</summary>
    public ReadOnlySpan<byte> Properties { get; } = properties;

    public ReadOnlySpan<byte> Payload { get; } = payload;
}
