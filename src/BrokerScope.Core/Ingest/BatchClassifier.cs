using BrokerScope.Core.Messages;

namespace BrokerScope.Core.Ingest;

/// <summary>
/// Classifies the payloads of a batch (UTF-8 / JSON validation is the most
/// expensive per-message step of recording) on a fixed set of worker threads.
/// The calling thread participates. No allocations per batch. An exception
/// on a worker is reported by <see cref="End"/> (as inner exception).
/// </summary>
internal sealed class BatchClassifier : IDisposable
{
    /// <summary>Batches smaller than this are classified on the calling thread.</summary>
    internal const int ParallelThreshold = 256;
    private const int ChunkSize = 64;

    private readonly Thread[] _workers;
    private readonly SemaphoreSlim _start = new(0);
    private readonly ManualResetEventSlim _done = new(false);
    private IngestProducer? _producer;
    private PayloadKind[]? _output;
    private int _count;
    private int _nextChunk;
    private int _active;
    private bool _parallel;
    private Exception? _error;
    private volatile bool _disposed;

    public BatchClassifier(int workerThreads)
    {
        _workers = new Thread[Math.Max(0, workerThreads)];
        for (int i = 0; i < _workers.Length; i++)
        {
            _workers[i] = new Thread(WorkerLoop) { IsBackground = true, Name = $"BrokerScope classify {i}" };
            _workers[i].Start();
        }
    }

    public int WorkerCount => _workers.Length;


    /// <summary>
    /// Starts classifying on the workers; the caller can do other work and must
    /// call <see cref="End"/>, where it joins in and waits for completion.
    /// </summary>
    public void Begin(IngestProducer producer, int count, PayloadKind[] output)
    {
        _producer = producer;
        _output = output;
        _count = count;
        _nextChunk = 0;
        _parallel = _workers.Length > 0 && count >= ParallelThreshold;
        if (_parallel)
        {
            _active = _workers.Length + 1;
            _done.Reset();
            _start.Release(_workers.Length);
        }
    }

    public void End()
    {
        if (_parallel)
        {
            Work();
            _done.Wait();
            Exception? error = _error;
            if (error is not null)
            {
                _error = null;
                _producer = null;
                _output = null;
                throw new InvalidOperationException("Payload classification failed.", error);
            }
        }
        else
        {
            for (int i = 0; i < _count; i++)
            {
                _output![i] = ClassifyEntry(_producer!, i);
            }
        }

        _producer = null;
        _output = null;
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        for (int i = 0; i < _workers.Length; i++)
        {
            _start.Release();
        }

        foreach (Thread worker in _workers)
        {
            worker.Join();
        }

        _start.Dispose();
        _done.Dispose();
    }

    private static PayloadKind ClassifyEntry(IngestProducer producer, int index)
    {
        ref IngestProducer.Entry entry = ref producer.GetEntry(index);
        return PayloadClassifier.Classify(producer.GetBytes(entry.Offset + entry.PropertiesLength, entry.PayloadLength));
    }

    private void WorkerLoop()
    {
        while (true)
        {
            _start.Wait();
            if (_disposed)
            {
                return;
            }

            Work();
        }
    }

    private void Work()
    {
        try
        {
            IngestProducer producer = _producer!;
            PayloadKind[] output = _output!;
            int count = _count;
            while (true)
            {
                int start = (Interlocked.Increment(ref _nextChunk) - 1) * ChunkSize;
                if (start >= count)
                {
                    break;
                }

                int end = Math.Min(start + ChunkSize, count);
                for (int i = start; i < end; i++)
                {
                    output[i] = ClassifyEntry(producer, i);
                }
            }
        }
        catch (Exception ex)
        {
            Interlocked.CompareExchange(ref _error, ex, null);
        }
        finally
        {
            if (Interlocked.Decrement(ref _active) == 0)
            {
                _done.Set();
            }
        }
    }
}
