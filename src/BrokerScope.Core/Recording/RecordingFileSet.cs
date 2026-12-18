using System.Text.Json;

namespace BrokerScope.Core.Recording;

/// <summary>
/// A sequence of JSONL files in one folder with size/count rollover. Writes go
/// through a reusable buffer straight to the file (no extra stream buffering).
/// Optionally writes a sidecar <c>.meta.json</c> per finished file with time
/// range, message count, byte size and the distinct topics it contains.
/// </summary>
internal sealed class RecordingFileSet : IDisposable
{
    private readonly string _directory;
    private readonly Func<int, string> _fileName;
    private readonly bool _writeSidecars;
    private readonly bool _skipExisting;
    private readonly RecordingOptions _options;
    private readonly byte[] _buffer;
    private readonly HashSet<int> _topicIds = [];
    private readonly List<string> _topics = [];
    private FileStream? _stream;
    private int _buffered;
    private int _nextIndex = 1;
    private long _firstTicks;
    private long _lastTicks;

    /// <param name="directory">Folder of the files.</param>
    /// <param name="fileName">File name for a 1-based file index.</param>
    /// <param name="writeSidecars">Write a <c>.meta.json</c> per finished file.</param>
    /// <param name="skipExisting">Skip indices whose file exists; otherwise an existing file is an <see cref="IOException"/>.</param>
    /// <param name="options">Recording options.</param>
    public RecordingFileSet(string directory, Func<int, string> fileName, bool writeSidecars, bool skipExisting, RecordingOptions options)
    {
        _directory = directory;
        _fileName = fileName;
        _writeSidecars = writeSidecars;
        _skipExisting = skipExisting;
        _options = options;
        _buffer = new byte[options.WriteBufferBytes];
    }

    public string? CurrentPath { get; private set; }

    public long FileBytes { get; private set; }

    public long FileMessages { get; private set; }

    public int FilesCompleted { get; private set; }

    public void Append(ReadOnlySpan<byte> line, long timestampTicks, int topicId, string topic)
    {
        if (_stream is not null && NeedsRollover(line.Length))
        {
            CloseCurrent();
        }

        _stream ??= OpenNext(timestampTicks);

        if (line.Length > _buffer.Length - _buffered)
        {
            Flush();
        }

        if (line.Length > _buffer.Length)
        {
            _stream.Write(line);
        }
        else
        {
            line.CopyTo(_buffer.AsSpan(_buffered));
            _buffered += line.Length;
        }

        FileBytes += line.Length;
        FileMessages++;
        _firstTicks = Math.Min(_firstTicks, timestampTicks); // clocks of connections may differ or jump
        _lastTicks = Math.Max(_lastTicks, timestampTicks);
        if (_writeSidecars && _topicIds.Add(topicId))
        {
            _topics.Add(topic);
        }
    }

    /// <summary>Writes buffered bytes to the file (OS cache). On failure the bytes are discarded, not retried.</summary>
    public void Flush()
    {
        if (_buffered > 0)
        {
            int count = _buffered;
            _buffered = 0;
            _stream!.Write(_buffer, 0, count);
        }
    }

    public void Dispose() => CloseCurrent();

    private bool NeedsRollover(int nextLength) =>
        (_options.MaxFileBytes > 0 && FileBytes + nextLength > _options.MaxFileBytes)
        || (_options.MaxFileMessages > 0 && FileMessages >= _options.MaxFileMessages);

    private FileStream OpenNext(long timestampTicks)
    {
        Directory.CreateDirectory(_directory);
        string path = Path.Combine(_directory, _fileName(_nextIndex++));
        while (_skipExisting && File.Exists(path))
        {
            path = Path.Combine(_directory, _fileName(_nextIndex++));
        }

        CurrentPath = path;
        FileBytes = 0;
        FileMessages = 0;
        _firstTicks = timestampTicks;
        _lastTicks = timestampTicks;
        _topicIds.Clear();
        _topics.Clear();
        return new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.Read, bufferSize: 0);
    }

    private void CloseCurrent()
    {
        if (_stream is null)
        {
            return;
        }

        try
        {
            Flush();
        }
        finally
        {
            _stream.Dispose();
            _stream = null;
        }

        FilesCompleted++;
        if (_writeSidecars)
        {
            WriteSidecar(CurrentPath!);
        }
    }

    private void WriteSidecar(string dataPath)
    {
        string path = Path.ChangeExtension(dataPath, ".meta.json");
        using FileStream stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.Read);
        using Utf8JsonWriter w = new Utf8JsonWriter(stream, new JsonWriterOptions
        {
            Encoder = JsonlFormatter.WriterOptions.Encoder,
            Indented = true,
        });
        w.WriteStartObject();
        w.WriteString(SidecarFields.File, Path.GetFileName(dataPath));
        w.WriteString(SidecarFields.First, new DateTime(_firstTicks, DateTimeKind.Utc));
        w.WriteString(SidecarFields.Last, new DateTime(_lastTicks, DateTimeKind.Utc));
        w.WriteNumber(SidecarFields.Count, FileMessages);
        w.WriteNumber(SidecarFields.Bytes, FileBytes);
        w.WriteStartArray(SidecarFields.Topics);
        for (int i = 0; i < _topics.Count; i++)
        {
            w.WriteStringValue(_topics[i]);
            if (w.BytesPending > 64 * 1024)
            {
                w.Flush(); // stream out instead of buffering a large topic list
            }
        }

        w.WriteEndArray();
        w.WriteEndObject();
    }
}

internal static class SidecarFields
{
    public const string File = "file";
    public const string First = "first";
    public const string Last = "last";
    public const string Count = "count";
    public const string Bytes = "bytes";
    public const string Topics = "topics";
}
