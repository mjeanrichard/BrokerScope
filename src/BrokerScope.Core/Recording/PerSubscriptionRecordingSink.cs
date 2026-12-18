using System.Globalization;
using System.Text.Json;
using BrokerScope.Core.Topics;

namespace BrokerScope.Core.Recording;

/// <summary>
/// Records into one folder per subscription inside a recording folder:
/// <code>
/// {recording}/{encoded filter}/subscription.json
///                             /000001.jsonl, 000001.meta.json, 000002.jsonl, ...
/// </code>
/// A message matching several subscriptions is written to each of their
/// streams. Messages matching no subscription are skipped. Folder names are
/// unique ignoring case (for case-insensitive file systems): a filter whose
/// name is taken, in this recording or by an existing folder of another
/// filter, gets a <c>~2</c>, <c>~3</c>, … suffix.
/// </summary>
public sealed class PerSubscriptionRecordingSink : RecordingSink
{
    public const string SubscriptionFileName = "subscription.json";

    private readonly string _directory;
    private readonly JsonlFormatter _formatter = new();
    private readonly Dictionary<string, RecordingFileSet> _byFilter = new(StringComparer.Ordinal);
    private readonly HashSet<string> _folderNames = new(StringComparer.OrdinalIgnoreCase);
    private readonly (string? Filter, RecordingFileSet? Files)[] _slots = new (string?, RecordingFileSet?)[SubscriptionSet.MaxSubscriptions];

    public PerSubscriptionRecordingSink(string recordingDirectory, RecordingOptions? options = null, int connectionIndex = -1)
        : base(options ?? new RecordingOptions(), recordingDirectory, connectionIndex)
    {
        _directory = Path.GetFullPath(recordingDirectory);
    }

    public string Directory => _directory;

    /// <summary>Messages skipped because they matched no subscription.</summary>
    public long UnmatchedCount { get; private set; }

    protected override long WriteCore(in RecordedMessage message)
    {
        var mask = message.SubscriptionMask;
        if (mask == 0)
        {
            UnmatchedCount++;
            return 0;
        }

        var line = _formatter.Format(in message, includeSubscriptions: false);
        long written = 0;
        while (mask != 0)
        {
            var slot = System.Numerics.BitOperations.TrailingZeroCount(mask);
            mask &= mask - 1;
            var files = GetFiles(slot, message.Subscriptions.Slots[slot]!);
            files.Append(line, message.TimestampTicks, message.TopicId, message.Topic);
            written += line.Length;
        }

        return written;
    }

    protected override void FlushCore()
    {
        foreach (var files in _byFilter.Values)
        {
            files.Flush();
        }
    }

    protected override void CloseCore()
    {
        _formatter.Dispose();
        foreach (var files in _byFilter.Values)
        {
            files.Dispose();
        }
    }

    private RecordingFileSet GetFiles(int slot, string filter)
    {
        ref var cached = ref _slots[slot];
        if (ReferenceEquals(cached.Filter, filter))
        {
            return cached.Files!;
        }

        if (!_byFilter.TryGetValue(filter, out var files))
        {
            var folder = ReserveFolder(filter);
            System.IO.Directory.CreateDirectory(folder);
            WriteSubscriptionFile(Path.Combine(folder, SubscriptionFileName), filter);
            files = new RecordingFileSet(
                folder,
                static index => string.Create(CultureInfo.InvariantCulture, $"{index:D6}.jsonl"),
                writeSidecars: true,
                skipExisting: true,
                Options);
            _byFilter.Add(filter, files);
        }

        cached = (filter, files);
        return files;
    }

    private string ReserveFolder(string filter)
    {
        var baseName = FolderName.Encode(filter);
        var name = baseName;
        for (var suffix = 2; ; suffix++)
        {
            var folder = Path.Combine(_directory, name);
            if (!_folderNames.Contains(name) && IsFreeOrSameFilter(folder, filter))
            {
                _folderNames.Add(name);
                return folder;
            }

            name = string.Create(CultureInfo.InvariantCulture, $"{baseName}~{suffix}");
        }
    }

    /// <summary>True if the folder does not exist or holds a recording of exactly this filter.</summary>
    private static bool IsFreeOrSameFilter(string folder, string filter)
    {
        if (!System.IO.Directory.Exists(folder))
        {
            return true;
        }

        try
        {
            return string.Equals(RecordingReader.ReadSubscriptionFilter(folder), filter, StringComparison.Ordinal);
        }
        catch (Exception ex) when (ex is IOException or JsonException or KeyNotFoundException or InvalidOperationException)
        {
            return false; // not a subscription folder of ours
        }
    }

    private static void WriteSubscriptionFile(string path, string filter)
    {
        using var stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.Read);
        using var w = new Utf8JsonWriter(stream, new JsonWriterOptions
        {
            Encoder = JsonlFormatter.WriterOptions.Encoder,
            Indented = true,
        });
        w.WriteStartObject();
        w.WriteString("filter", filter);
        w.WriteEndObject();
    }
}
