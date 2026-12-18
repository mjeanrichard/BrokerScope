using System.Buffers;
using BrokerScope.Core.Topics;

namespace BrokerScope.Core.Ingest;

/// <summary>What a producer does when its ingest buffer is full.</summary>
public enum BackpressureMode
{
    /// <summary>Wait for space (slows the network reader; nothing is lost locally).</summary>
    Block,

    /// <summary>Drop the incoming message and count it.</summary>
    Drop,
}

/// <summary>
/// Write side of one connection's ingest queue: a single-producer /
/// single-consumer ring of entries plus a byte ring holding properties and
/// payload. Writing copies the data once and allocates nothing.
/// Only one thread may write at a time.
/// </summary>
[System.Diagnostics.CodeAnalysis.SuppressMessage(
    "Design",
    "CA1001:Types that own disposable fields should be disposable",
    Justification = "The event never allocates a kernel handle (WaitHandle is not used); lifetime is tied to the pipeline.")]
public sealed class IngestProducer
{
    private readonly IngestPipeline _pipeline;
    private readonly byte[] _data;
    private readonly Entry[] _entries;
    private readonly int _entryMask;
    private readonly ManualResetEventSlim _spaceAvailable = new(false);
    private SubscriptionSet _subscriptions = SubscriptionSet.Empty;

    // Producer-owned positions (monotonic).
    private long _byteHead;
    private long _entryHead;

    // Consumer-owned positions (monotonic), published with Volatile.Write.
    private long _byteTail;
    private long _entryTail;

    private int _producerWaiting;
    private long _receivedCount;
    private long _droppedCount;

    internal IngestProducer(IngestPipeline pipeline, int connectionIndex, string name, IngestPipelineOptions options)
    {
        _pipeline = pipeline;
        ConnectionIndex = connectionIndex;
        Name = name;
        _data = new byte[options.IngestBufferBytes];
        _entries = new Entry[options.IngestQueueEntries];
        _entryMask = options.IngestQueueEntries - 1;
        Backpressure = options.Backpressure;
    }

    public int ConnectionIndex { get; }

    public string Name { get; }

    public BackpressureMode Backpressure { get; }

    /// <summary>Messages accepted into the queue.</summary>
    public long ReceivedCount => Volatile.Read(ref _receivedCount);

    /// <summary>Messages dropped (buffer full in Drop mode, too large, or pipeline stopped).</summary>
    public long DroppedCount => Volatile.Read(ref _droppedCount);

    /// <summary>Current subscriptions; used to match topics for recording.</summary>
    public SubscriptionSet Subscriptions
    {
        get => Volatile.Read(ref _subscriptions);
        set => Volatile.Write(ref _subscriptions, value ?? throw new ArgumentNullException(nameof(value)));
    }

    public bool TryWrite(string topic, byte qos, bool retain, ReadOnlySpan<byte> properties, ReadOnlySpan<byte> payload)
    {
        if (!Reserve(topic, properties.Length + payload.Length, out int offset))
        {
            return false;
        }

        properties.CopyTo(_data.AsSpan(offset));
        payload.CopyTo(_data.AsSpan(offset + properties.Length));
        Publish(topic, qos, retain, properties.Length, payload.Length);
        return true;
    }

    public bool TryWrite(string topic, byte qos, bool retain, ReadOnlySpan<byte> properties, in ReadOnlySequence<byte> payload)
    {
        if (payload.IsSingleSegment)
        {
            return TryWrite(topic, qos, retain, properties, payload.FirstSpan);
        }

        int payloadLength = (int)Math.Min(payload.Length, int.MaxValue); // larger never fits the buffer
        if (!Reserve(topic, properties.Length + payloadLength, out int offset))
        {
            return false;
        }

        properties.CopyTo(_data.AsSpan(offset));
        payload.CopyTo(_data.AsSpan(offset + properties.Length));
        Publish(topic, qos, retain, properties.Length, payloadLength);
        return true;
    }

    /// <summary>Test hook invoked on the producer thread just before it checks whether to wait for space.</summary>
    internal Action? OnWaitForSpaceForTesting { get; set; }

    // ---------------- consumer side (pipeline thread only) ----------------

    internal int Available => (int)(Volatile.Read(ref _entryHead) - _entryTail);

    internal ref Entry GetEntry(int i) => ref _entries[(_entryTail + i) & _entryMask];

    internal ReadOnlySpan<byte> GetBytes(int offset, int length) => _data.AsSpan(offset, length);

    /// <summary>Frees the first <paramref name="count"/> entries and their bytes.</summary>
    internal void Release(int count)
    {
        ref Entry last = ref GetEntry(count - 1);
        Volatile.Write(ref _byteTail, last.ByteEnd);
        Volatile.Write(ref _entryTail, _entryTail + count);
        Interlocked.MemoryBarrier();
        if (Volatile.Read(ref _producerWaiting) != 0)
        {
            _spaceAvailable.Set();
        }
    }

    /// <summary>Wakes a producer blocked on a full buffer (used on stop).</summary>
    internal void WakeProducer() => _spaceAvailable.Set();

    // ---------------- producer internals ----------------

    private bool Reserve(string topic, int length, out int offset)
    {
        ArgumentNullException.ThrowIfNull(topic);
        SpinWait spin = default(SpinWait);
        while (true)
        {
            if (length > _data.Length || !_pipeline.IsAccepting)
            {
                break;
            }

            if (TryReserve(length, out offset))
            {
                return true;
            }

            if (Backpressure == BackpressureMode.Drop)
            {
                break;
            }

            if (!spin.NextSpinWillYield)
            {
                spin.SpinOnce();
                continue;
            }

            WaitForSpace(length);
        }

        offset = 0;
        Volatile.Write(ref _droppedCount, _droppedCount + 1);
        return false;
    }

    private void WaitForSpace(int length)
    {
        _spaceAvailable.Reset();
        Volatile.Write(ref _producerWaiting, 1);
        Interlocked.MemoryBarrier();
        OnWaitForSpaceForTesting?.Invoke();
        if (!HasSpace(length) && _pipeline.IsAccepting)
        {
            _spaceAvailable.Wait(50);
        }

        Volatile.Write(ref _producerWaiting, 0);
    }

    private bool HasSpace(int length) => TryReserveCore(length, commit: false, out _);

    private bool TryReserve(int length, out int offset) => TryReserveCore(length, commit: true, out offset);

    private bool TryReserveCore(int length, bool commit, out int offset)
    {
        offset = 0;
        if (_entryHead - Volatile.Read(ref _entryTail) >= _entries.Length)
        {
            return false;
        }

        int capacity = _data.Length;
        int position = (int)(_byteHead % capacity);
        long start = capacity - position >= length ? _byteHead : _byteHead + (capacity - position);
        long end = start + length;
        if (end - Volatile.Read(ref _byteTail) > capacity)
        {
            return false;
        }

        if (commit)
        {
            offset = (int)(start % capacity);
            _byteHead = end;
        }

        return true;
    }

    private void Publish(string topic, byte qos, bool retain, int propertiesLength, int payloadLength)
    {
        ref Entry entry = ref _entries[_entryHead & _entryMask];
        entry.Topic = topic;
        entry.Timestamp = _pipeline.TimeProvider.GetUtcNow().UtcTicks;
        entry.ByteEnd = _byteHead;
        entry.Offset = (int)((_byteHead - propertiesLength - payloadLength) % _data.Length);
        entry.PropertiesLength = propertiesLength;
        entry.PayloadLength = payloadLength;
        entry.Qos = qos;
        entry.Retain = retain;
        Volatile.Write(ref _entryHead, _entryHead + 1);
        Volatile.Write(ref _receivedCount, _receivedCount + 1);
        _pipeline.SignalData();
    }

    internal struct Entry
    {
        public string Topic;
        public long Timestamp;
        public long ByteEnd;
        public int Offset;
        public int PropertiesLength;
        public int PayloadLength;
        public byte Qos;
        public bool Retain;
    }
}
