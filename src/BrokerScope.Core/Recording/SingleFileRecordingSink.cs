using System.Globalization;

namespace BrokerScope.Core.Recording;

/// <summary>
/// Records every message once, in arrival order, to one JSONL file chosen by
/// the user. Each line lists the subscriptions it matched (<c>subs</c>). With
/// rollover enabled files are named <c>{name}.000001{ext}</c>, … (existing
/// files are skipped); without rollover the file must not exist yet.
/// </summary>
public sealed class SingleFileRecordingSink : RecordingSink
{
    private readonly JsonlFormatter _formatter = new();
    private readonly RecordingFileSet _files;

    /// <exception cref="IOException">Rollover is off and the file exists.</exception>
    public SingleFileRecordingSink(string filePath, RecordingOptions? options = null, int connectionIndex = -1)
        : base(options ?? new RecordingOptions { MaxFileBytes = 0 }, filePath, connectionIndex)
    {
        string fullPath = Path.GetFullPath(filePath);
        string directory = Path.GetDirectoryName(fullPath)!;
        string name = Path.GetFileName(fullPath);
        string stem = Path.GetFileNameWithoutExtension(fullPath);
        string extension = Path.GetExtension(fullPath);
        if (!Options.RollsOver && File.Exists(fullPath))
        {
            throw new IOException($"Recording file already exists: {fullPath}");
        }

        Func<int, string> fileName = Options.RollsOver
            ? index => string.Create(CultureInfo.InvariantCulture, $"{stem}.{index:D6}{extension}")
            : _ => name;
        _files = new RecordingFileSet(directory, fileName, writeSidecars: false, skipExisting: Options.RollsOver, Options);
    }

    /// <summary>Path of the file currently being written (null before the first message).</summary>
    public string? CurrentPath => _files.CurrentPath;

    protected override long WriteCore(in RecordedMessage message)
    {
        ReadOnlySpan<byte> line = _formatter.Format(in message, includeSubscriptions: true);
        _files.Append(line, message.TimestampTicks, message.TopicId, message.Topic);
        return line.Length;
    }

    protected override void FlushCore() => _files.Flush();

    protected override void CloseCore()
    {
        _formatter.Dispose();
        _files.Dispose();
    }
}
