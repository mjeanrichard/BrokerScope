using System.Collections.Concurrent;
using BrokerScope.Core.Messages;
using BrokerScope.Core.Recording;
using BrokerScope.Core.Topics;
using BrokerScope.Core.Tree;
using BrokerScope.Core.Window;

namespace BrokerScope.Core.Ingest;

/// <summary>
/// Moves messages from connection queues into the topic tree, the in-memory
/// window and recording sinks. One dedicated thread consumes all queues in
/// batches. Tree and window are updated under <see cref="SyncRoot"/> (hold it
/// briefly to read them from the UI); recording happens outside the lock.
/// A sink that throws is detached and completed. Any other error stops the
/// pipeline: it stops accepting messages, completes all sinks and reports the
/// exception in <see cref="Error"/>.
/// </summary>
public sealed class IngestPipeline : IDisposable
{
    private readonly IngestPipelineOptions _options;
    private readonly Lock _configLock = new();
    private readonly ManualResetEventSlim _dataAvailable = new(false);
    private readonly ConcurrentQueue<(IRecordingSink Sink, TaskCompletionSource Done)> _removals = new();
    private readonly int[] _batchNodes;
    private readonly ulong[] _batchMasks;
    private readonly PayloadKind[] _batchKinds;
    private readonly BatchClassifier _classifier;
    private IngestProducer[] _producers = [];
    private IRecordingSink[] _sinks = [];
    private Thread? _thread;
    private int _consumerSleeping;
    private volatile bool _stopRequested;
    private volatile bool _accepting = true;
    private volatile bool _faulted;
    private long _processedCount;

    public IngestPipeline(IngestPipelineOptions? options = null)
    {
        _options = options ?? new IngestPipelineOptions();
        _options.Validate();
        Tree = new TopicTree(_options.PreviewBytes);
        Window = new MessageWindow(_options.PerTopicLimit, _options.WindowMemoryCapBytes);
        _batchNodes = new int[_options.MaxBatchSize];
        _batchMasks = new ulong[_options.MaxBatchSize];
        _batchKinds = new PayloadKind[_options.MaxBatchSize];
        _classifier = new BatchClassifier(_options.ClassifierThreads);
    }

    /// <summary>Hold while reading <see cref="Tree"/> or <see cref="Window"/> from another thread.</summary>
    public Lock SyncRoot { get; } = new();

    public TopicTree Tree { get; }

    public MessageWindow Window { get; }

    public TimeProvider TimeProvider => _options.TimeProvider;

    public bool IsRunning => _thread is not null && !_stopRequested && !_faulted;

    /// <summary>The error that stopped the consumer thread, if any.</summary>
    public Exception? Error { get; private set; }

    public long ProcessedCount => Volatile.Read(ref _processedCount);

    internal bool IsAccepting => _accepting;

    /// <summary>Test hook invoked once per batch on the consumer thread.</summary>
    internal Action? OnBatchForTesting { get; set; }

    /// <summary>Test hook invoked on the consumer thread just before it checks whether to sleep.</summary>
    internal Action? OnWaitForTesting { get; set; }

    /// <summary>Registers a connection and returns its queue writer.</summary>
    public IngestProducer AddConnection(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        lock (_configLock)
        {
            int index;
            lock (SyncRoot)
            {
                index = Tree.AddConnection(name);
            }

            IngestProducer producer = new IngestProducer(this, index, name, _options);
            _producers = [.. _producers, producer];
            return producer;
        }
    }

    /// <summary>
    /// Removes the messages of a node, and optionally of all its descendants, from
    /// the tree statistics and the in-memory window.
    /// </summary>
    public void ClearMessages(int nodeId, bool includeDescendants)
    {
        lock (SyncRoot)
        {
            Stack<int> pending = new Stack<int>();
            pending.Push(nodeId);
            while (pending.Count > 0)
            {
                int id = pending.Pop();
                Tree.ClearMessages(id);
                Window.ClearTopic(id);
                if (!includeDescendants)
                {
                    continue;
                }

                for (int child = Tree.GetFirstChild(id); child != TopicTree.None; child = Tree.GetNextSibling(child))
                {
                    pending.Push(child);
                }
            }
        }
    }

    /// <summary>Starts the consumer thread.</summary>
    public void Start()
    {
        ObjectDisposedException.ThrowIf(_stopRequested, this);
        if (_thread is not null)
        {
            throw new InvalidOperationException("Pipeline already started.");
        }

        _thread = new Thread(Run) { IsBackground = true, Name = "BrokerScope ingest" };
        _thread.Start();
    }

    /// <summary>
    /// Stops accepting messages, processes everything already queued, completes
    /// all sinks and stops the consumer thread.
    /// </summary>
    /// <exception cref="InvalidOperationException">Called on the consumer thread (from a sink) or while holding <see cref="SyncRoot"/>; both would deadlock.</exception>
    public void Stop()
    {
        if (_stopRequested)
        {
            return;
        }

        if (Thread.CurrentThread == _thread || SyncRoot.IsHeldByCurrentThread)
        {
            throw new InvalidOperationException("Stop must not be called from a sink or while holding SyncRoot.");
        }

        _accepting = false;
        foreach (IngestProducer producer in _producers)
        {
            producer.WakeProducer();
        }

        _stopRequested = true;
        if (_thread is null)
        {
            ProcessAvailable();
            CompleteAll();
            return;
        }

        _dataAvailable.Set();
        _thread.Join();
    }

    public void Dispose()
    {
        Stop();
        _classifier.Dispose();
        _dataAvailable.Dispose();
    }

    public void AddSink(IRecordingSink sink)
    {
        ArgumentNullException.ThrowIfNull(sink);
        lock (_configLock)
        {
            ObjectDisposedException.ThrowIf(_stopRequested, this);
            if (_faulted)
            {
                throw new InvalidOperationException("Pipeline stopped after an error.", Error);
            }

            _sinks = [.. _sinks, sink];
        }
    }

    /// <summary>
    /// Detaches a sink and completes it on the pipeline thread after the current
    /// batch. The task finishes once <see cref="IRecordingSink.Complete"/> returned
    /// and fails with its exception if it threw.
    /// </summary>
    public Task RemoveSinkAsync(IRecordingSink sink)
    {
        ArgumentNullException.ThrowIfNull(sink);
        TaskCompletionSource done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_configLock)
        {
            if (Array.IndexOf(_sinks, sink) < 0)
            {
                return Task.CompletedTask;
            }

            _sinks = [.. _sinks.Where(s => s != sink)];
            if (_thread is null || _stopRequested)
            {
                sink.Complete();
                return Task.CompletedTask;
            }

            _removals.Enqueue((sink, done));
        }

        _dataAvailable.Set();
        return done.Task;
    }

    /// <summary>
    /// Processes everything queued right now on the calling thread. Only for use
    /// when the consumer thread is not running (tests, benchmarks).
    /// </summary>
    public int ProcessAvailable()
    {
        if (IsRunning)
        {
            throw new InvalidOperationException("Consumer thread is running.");
        }

        int total = 0;
        int processed;
        do
        {
            processed = ProcessAllProducers();
            total += processed;
        }
        while (processed > 0);

        return total;
    }

    internal void SignalData()
    {
        Interlocked.MemoryBarrier();
        if (Volatile.Read(ref _consumerSleeping) != 0)
        {
            _dataAvailable.Set();
        }
    }

    private void Run()
    {
        try
        {
            RunLoop();
        }
        catch (Exception ex)
        {
            Fail(ex);
        }
    }

    private void Fail(Exception error)
    {
        Error = error;
        IRecordingSink[] sinks;
        lock (_configLock)
        {
            // Detach all sinks at once: AddSink now throws and RemoveSinkAsync
            // finds nothing to remove, so no removal is queued after this.
            _faulted = true;
            sinks = _sinks;
            _sinks = [];
        }

        _accepting = false;
        foreach (IngestProducer? producer in Volatile.Read(ref _producers))
        {
            producer.WakeProducer();
        }

        ApplyRemovals();
        foreach (IRecordingSink sink in sinks)
        {
            TryComplete(sink);
        }
    }

    private void RunLoop()
    {
        SpinWait spin = default(SpinWait);
        while (true)
        {
            ApplyRemovals();
            if (ProcessAllProducers() > 0)
            {
                spin.Reset();
                continue;
            }

            if (_stopRequested)
            {
                // Producers stopped accepting before the flag was set and the last
                // pass processed nothing, so the queues are drained.
                ApplyRemovals();
                CompleteAll();
                return;
            }

            if (!spin.NextSpinWillYield)
            {
                spin.SpinOnce();
                continue;
            }

            WaitForData();
            spin.Reset();
        }
    }

    private void WaitForData()
    {
        _dataAvailable.Reset();
        Volatile.Write(ref _consumerSleeping, 1);
        Interlocked.MemoryBarrier();
        OnWaitForTesting?.Invoke();
        if (!AnyAvailable() && !_stopRequested && _removals.IsEmpty)
        {
            _dataAvailable.Wait();
        }

        Volatile.Write(ref _consumerSleeping, 0);
    }

    private bool AnyAvailable()
    {
        foreach (IngestProducer? producer in Volatile.Read(ref _producers))
        {
            if (producer.Available > 0)
            {
                return true;
            }
        }

        return false;
    }

    private void ApplyRemovals()
    {
        while (_removals.TryDequeue(out (IRecordingSink Sink, TaskCompletionSource Done) removal))
        {
            try
            {
                removal.Sink.Complete();
                removal.Done.SetResult();
            }
            catch (Exception ex)
            {
                removal.Done.SetException(ex);
            }
        }
    }

    private void CompleteAll()
    {
        IRecordingSink[] sinks;
        lock (_configLock)
        {
            sinks = _sinks;
            _sinks = [];
        }

        foreach (IRecordingSink sink in sinks)
        {
            TryComplete(sink);
        }

        // A RemoveSinkAsync that took the sink out of _sinks before the lock above
        // queued it; complete it here so its task does not hang.
        ApplyRemovals();
    }

    /// <summary>Completes a sink; a failure must not keep other sinks from completing.</summary>
    private static void TryComplete(IRecordingSink sink)
    {
        try
        {
            sink.Complete();
        }
        catch (Exception)
        {
            // The sink failed while closing; it is detached either way.
        }
    }

    /// <summary>Detaches a sink that threw and returns the current sinks.</summary>
    private IRecordingSink[] DetachFailedSink(IRecordingSink sink)
    {
        bool attached;
        lock (_configLock)
        {
            attached = Array.IndexOf(_sinks, sink) >= 0;
            _sinks = [.. _sinks.Where(s => s != sink)];
        }

        if (attached)
        {
            TryComplete(sink); // otherwise a pending removal completes it
        }

        return Volatile.Read(ref _sinks);
    }

    private int ProcessAllProducers()
    {
        int total = 0;
        foreach (IngestProducer? producer in Volatile.Read(ref _producers))
        {
            total += ProcessBatch(producer);
        }

        return total;
    }

    private int ProcessBatch(IngestProducer producer)
    {
        int count = Math.Min(producer.Available, _batchNodes.Length);
        if (count == 0)
        {
            return 0;
        }

        OnBatchForTesting?.Invoke();
        int connection = producer.ConnectionIndex;
        SubscriptionSet subscriptions = producer.Subscriptions;
        int[] nodes = _batchNodes;
        ulong[] masks = _batchMasks;

        // Classification for recording runs on worker threads while the tree is updated.
        IRecordingSink[] sinks = Volatile.Read(ref _sinks);
        if (sinks.Length > 0)
        {
            _classifier.Begin(producer, count, _batchKinds);
        }

        lock (SyncRoot)
        {
            for (int i = 0; i < count; i++)
            {
                ref IngestProducer.Entry entry = ref producer.GetEntry(i);
                ReadOnlySpan<byte> properties = producer.GetBytes(entry.Offset, entry.PropertiesLength);
                ReadOnlySpan<byte> payload = producer.GetBytes(entry.Offset + entry.PropertiesLength, entry.PayloadLength);
                int node = Tree.GetOrAddTopic(connection, entry.Topic);
                Tree.RecordMessage(node, entry.Timestamp, payload);
                Window.Add(node, entry.Timestamp, entry.Qos, entry.Retain, properties, payload);
                nodes[i] = node;
                masks[i] = GetSubscriptionMask(node, entry.Topic, subscriptions);
            }
        }

        if (sinks.Length > 0)
        {
            PayloadKind[] kinds = _batchKinds;
            _classifier.End();
            for (int i = 0; i < count; i++)
            {
                ref IngestProducer.Entry entry = ref producer.GetEntry(i);
                RecordedMessage message = new RecordedMessage(
                    connection,
                    producer.Name,
                    entry.Topic,
                    nodes[i],
                    entry.Timestamp,
                    entry.Qos,
                    entry.Retain,
                    producer.GetBytes(entry.Offset, entry.PropertiesLength),
                    producer.GetBytes(entry.Offset + entry.PropertiesLength, entry.PayloadLength),
                    masks[i],
                    subscriptions,
                    kinds[i]);
                foreach (IRecordingSink? sink in sinks)
                {
                    try
                    {
                        sink.Write(in message);
                    }
                    catch (Exception)
                    {
                        sinks = DetachFailedSink(sink); // used from the next message on
                    }
                }
            }

            foreach (IRecordingSink? sink in sinks)
            {
                try
                {
                    sink.EndBatch();
                }
                catch (Exception)
                {
                    DetachFailedSink(sink);
                }
            }
        }

        producer.Release(count);
        Volatile.Write(ref _processedCount, _processedCount + count);
        return count;
    }

    private ulong GetSubscriptionMask(int node, string topic, SubscriptionSet subscriptions)
    {
        if (Tree.TryGetSubscriptionMask(node, subscriptions.Version, out ulong mask))
        {
            return mask;
        }

        mask = subscriptions.Match(topic);
        Tree.SetSubscriptionMask(node, subscriptions.Version, mask);
        return mask;
    }
}
