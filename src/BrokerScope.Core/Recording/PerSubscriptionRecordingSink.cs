using System.Globalization;
using System.Runtime.ExceptionServices;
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
        ulong mask = message.SubscriptionMask;
        if (mask == 0)
        {
            UnmatchedCount++;
            return 0;
        }

        ReadOnlySpan<byte> line = _formatter.Format(in message, includeSubscriptions: false);
        long written = 0;
        while (mask != 0)
        {
            int slot = System.Numerics.BitOperations.TrailingZeroCount(mask);
            mask &= mask - 1;
            RecordingFileSet files = GetFiles(slot, message.Subscriptions.Slots[slot]!);
            files.Append(line, message.TimestampTicks, message.TopicId, message.Topic);
            written += line.Length;
        }

        return written;
    }

    protected override void FlushCore()
    {
        foreach (RecordingFileSet files in _byFilter.Values)
        {
            files.Flush();
        }
    }

    /// <summary>Closes every stream even if some fail; rethrows the first failure.</summary>
    protected override void CloseCore()
    {
        _formatter.Dispose();
        ExceptionDispatchInfo? first = null;
        foreach (RecordingFileSet files in _byFilter.Values)
        {
            try
            {
                files.Dispose();
            }
            catch (Exception ex)
            {
                first ??= ExceptionDispatchInfo.Capture(ex);
            }
        }

        first?.Throw();
    }

    private RecordingFileSet GetFiles(int slot, string filter)
    {
        ref (string? Filter, RecordingFileSet? Files) cached = ref _slots[slot];
        if (ReferenceEquals(cached.Filter, filter))
        {
            return cached.Files!;
        }

        if (!_byFilter.TryGetValue(filter, out RecordingFileSet? files))
        {
            string folder = ReserveFolder(filter);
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
        string baseName = FolderName.Encode(filter);
        string name = baseName;
        for (int suffix = 2; ; suffix++)
        {
            string folder = Path.Combine(_directory, name);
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
        using FileStream stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.Read);
        using Utf8JsonWriter w = new Utf8JsonWriter(stream, new JsonWriterOptions
        {
            Encoder = JsonlFormatter.WriterOptions.Encoder,
            Indented = true,
        });
        w.WriteStartObject();
        w.WriteString("filter", filter);
        w.WriteEndObject();
    }
}
