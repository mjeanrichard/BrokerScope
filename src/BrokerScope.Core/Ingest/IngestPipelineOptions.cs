namespace BrokerScope.Core.Ingest;

public sealed class IngestPipelineOptions
{
    /// <summary>Byte buffer per connection for queued properties + payloads.</summary>
    public int IngestBufferBytes { get; init; } = 64 * 1024 * 1024;

    /// <summary>Queued messages per connection; must be a power of two.</summary>
    public int IngestQueueEntries { get; init; } = 64 * 1024;

    public BackpressureMode Backpressure { get; init; } = BackpressureMode.Block;

    /// <summary>Maximum messages processed per batch (per connection).</summary>
    public int MaxBatchSize { get; init; } = 4096;

    /// <summary>Messages kept in memory per topic for the UI.</summary>
    public int PerTopicLimit { get; init; } = 50;

    /// <summary>Overall memory cap for the in-memory message window.</summary>
    public long WindowMemoryCapBytes { get; init; } = 256L * 1024 * 1024;

    /// <summary>Payload preview bytes per tree node (0 or a power of two up to 1024).</summary>
    public int PreviewBytes { get; init; } = 64;

    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>
    /// Extra threads classifying payloads (UTF-8 / JSON validation) for recording.
    /// 0 classifies on the pipeline thread.
    /// </summary>
    public int ClassifierThreads { get; init; } = Math.Clamp((Environment.ProcessorCount / 2) - 1, 0, 8);

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(IngestBufferBytes, 1024, nameof(IngestBufferBytes));
        if (IngestQueueEntries < 2 || (IngestQueueEntries & (IngestQueueEntries - 1)) != 0)
        {
            throw new ArgumentOutOfRangeException(nameof(IngestQueueEntries), "Must be a power of two >= 2.");
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(MaxBatchSize, 1, nameof(MaxBatchSize));
        ArgumentOutOfRangeException.ThrowIfNegative(ClassifierThreads, nameof(ClassifierThreads));
        ArgumentNullException.ThrowIfNull(TimeProvider, nameof(TimeProvider));
    }
}
