namespace BrokerScope.Core.Recording;

/// <summary>
/// Common behavior of file recordings: optional connection filter, free disk
/// space checks, and turning errors (I/O or any other) into
/// <see cref="RecordingStatus.Faulted"/> instead of exceptions on the pipeline thread.
/// </summary>
public abstract class RecordingSink : IRecordingSink, IDisposable
{
    private readonly int _connectionIndex;
    private readonly Lock _lock = new(); // Complete/Dispose may come from another thread than Write
    private long _bytesSinceDiskCheck;
    private volatile RecordingStatus _status;
    private long _messagesWritten;
    private long _bytesWritten;

    /// <param name="options">Recording options.</param>
    /// <param name="probePath">Path used to determine the volume for disk space checks.</param>
    /// <param name="connectionIndex">Only record this connection; -1 records all.</param>
    protected RecordingSink(RecordingOptions options, string probePath, int connectionIndex)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(probePath);
        Options = options;
        ProbePath = probePath;
        _connectionIndex = connectionIndex;
        _bytesSinceDiskCheck = long.MaxValue; // check before the first write
    }

    public RecordingStatus Status => _status;

    /// <summary>The error that stopped the recording, if any.</summary>
    public Exception? Error { get; private set; }

    public long MessagesWritten => Volatile.Read(ref _messagesWritten);

    /// <summary>Bytes of JSONL written (counted once per stream a message goes to).</summary>
    public long BytesWritten => Volatile.Read(ref _bytesWritten);

    protected RecordingOptions Options { get; }

    protected string ProbePath { get; }

    public void Write(in RecordedMessage message)
    {
        if (_connectionIndex >= 0 && message.ConnectionIndex != _connectionIndex)
        {
            return;
        }

        lock (_lock)
        {
            WriteLocked(in message);
        }
    }

    public void EndBatch()
    {
        lock (_lock)
        {
            if (_status != RecordingStatus.Recording)
            {
                return;
            }

            try
            {
                FlushCore();
            }
            catch (Exception ex)
            {
                Stop(RecordingStatus.Faulted, ex);
            }
        }
    }

    /// <summary>Completes the recording if still running; safe to call from any thread.</summary>
    public void Complete()
    {
        lock (_lock)
        {
            if (_status == RecordingStatus.Recording)
            {
                Stop(RecordingStatus.Completed, null);
            }
        }
    }

    /// <summary>Completes the recording if still running (normally done by the pipeline).</summary>
    public void Dispose()
    {
        Complete();
        GC.SuppressFinalize(this);
    }

    /// <summary>Writes one message; returns bytes written (0 if skipped).</summary>
    protected abstract long WriteCore(in RecordedMessage message);

    protected abstract void FlushCore();

    /// <summary>Closes all files; must not throw for already-closed files.</summary>
    protected abstract void CloseCore();

    private void WriteLocked(in RecordedMessage message)
    {
        if (_status != RecordingStatus.Recording)
        {
            return;
        }

        try
        {
            if (_bytesSinceDiskCheck >= Options.DiskCheckIntervalBytes)
            {
                _bytesSinceDiskCheck = 0;
                if (Options.FreeSpaceProbe(ProbePath) < Options.MinFreeDiskBytes)
                {
                    Stop(RecordingStatus.StoppedLowDiskSpace, null);
                    return;
                }
            }

            long written = WriteCore(in message);
            if (written > 0)
            {
                _bytesSinceDiskCheck += written;
                Volatile.Write(ref _bytesWritten, _bytesWritten + written);
                Volatile.Write(ref _messagesWritten, _messagesWritten + 1);
            }
        }
        catch (Exception ex)
        {
            Stop(RecordingStatus.Faulted, ex);
        }
    }

    private void Stop(RecordingStatus status, Exception? error)
    {
        Error = error;
        try
        {
            CloseCore();
        }
        catch (Exception ex)
        {
            Error ??= ex;
            status = RecordingStatus.Faulted;
        }

        _status = status;
    }
}
