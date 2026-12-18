using System.Text.Json;
using BrokerScope.Core.Memory;
using BrokerScope.Core.Messages;

namespace BrokerScope.Core.Recording;

/// <summary>A message read back from a recording.</summary>
public sealed class RecordingEntry
{
    public required DateTime Timestamp { get; init; }

    public required string Connection { get; init; }

    public required string Topic { get; init; }

    public required byte Qos { get; init; }

    public required bool Retain { get; init; }

    /// <summary>Encoding used in the file: utf8, json or base64.</summary>
    public required string Encoding { get; init; }

    /// <summary>Original payload bytes.</summary>
    public required byte[] Payload { get; init; }

    /// <summary>Properties re-encoded as a blob (see <see cref="MessagePropertyReader"/>).</summary>
    public required byte[] Properties { get; init; }

    /// <summary>Matched subscriptions (single-file layout only).</summary>
    public required IReadOnlyList<string> Subscriptions { get; init; }
}

/// <summary>Contents of a <c>.meta.json</c> sidecar.</summary>
public sealed record RecordingFileInfo(string File, DateTime First, DateTime Last, long Count, long Bytes, IReadOnlyList<string> Topics);

/// <summary>Reads recordings written by the recording sinks.</summary>
public static class RecordingReader
{
    /// <summary>Embedded JSON payloads sit one level below the line object.</summary>
    private static readonly JsonReaderOptions s_lineOptions = new() { MaxDepth = PayloadClassifier.MaxJsonDepth + 1 };

    /// <summary>
    /// Reads all messages of a JSONL file in order. A last line without newline that
    /// does not parse (file cut off by a crash or still being written) is ignored.
    /// </summary>
    public static IEnumerable<RecordingEntry> ReadFile(string path)
    {
        using FileStream stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 1, FileOptions.SequentialScan);
        byte[] buffer = new byte[64 * 1024];
        int filled = 0;
        while (true)
        {
            if (filled == buffer.Length)
            {
                Array.Resize(ref buffer, buffer.Length * 2);
            }

            int read = stream.Read(buffer, filled, buffer.Length - filled);
            filled += read;
            int start = 0;
            while (true)
            {
                int newline = Array.IndexOf(buffer, (byte)'\n', start, filled - start);
                if (newline < 0)
                {
                    break;
                }

                if (newline > start)
                {
                    yield return ParseLine(buffer.AsSpan(start, newline - start));
                }

                start = newline + 1;
            }

            Buffer.BlockCopy(buffer, start, buffer, 0, filled - start);
            filled -= start;

            if (read == 0)
            {
                RecordingEntry? tail = filled > 0 ? TryParseTail(buffer.AsSpan(0, filled)) : null;
                if (tail is not null)
                {
                    yield return tail;
                }

                yield break;
            }
        }
    }

    private static RecordingEntry? TryParseTail(ReadOnlySpan<byte> line)
    {
        try
        {
            return ParseLine(line);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>Parses one JSONL line.</summary>
    public static RecordingEntry ParseLine(ReadOnlySpan<byte> line)
    {
        Utf8JsonReader reader = new Utf8JsonReader(line, s_lineOptions);
        Expect(ref reader, JsonTokenType.StartObject);
        DateTime timestamp = default;
        string connection = string.Empty, topic = string.Empty, encoding = "utf8";
        byte qos = 0;
        bool retain = false;
        byte[] payload = [];
        byte[] properties = [];
        List<string> subscriptions = [];
        int payloadStart = -1;
        int payloadEnd = -1;
        bool payloadIsString = false;

        while (Next(ref reader, JsonTokenType.PropertyName))
        {
            string? name = reader.GetString();
            reader.Read();
            switch (name)
            {
                case "t":
                    timestamp = reader.GetDateTime().ToUniversalTime();
                    break;
                case "c":
                    connection = reader.GetString()!;
                    break;
                case "topic":
                    topic = reader.GetString()!;
                    break;
                case "qos":
                    qos = reader.GetByte();
                    break;
                case "retain":
                    retain = reader.GetBoolean();
                    break;
                case "enc":
                    encoding = reader.GetString()!;
                    break;
                case "payload":
                    if (reader.TokenType == JsonTokenType.String)
                    {
                        payloadIsString = true;
                        payload = ReadUnescapedUtf8(ref reader);
                    }
                    else
                    {
                        payloadStart = (int)reader.TokenStartIndex;
                        reader.Skip();
                        payloadEnd = (int)reader.BytesConsumed;
                    }

                    break;
                case "props":
                    properties = ReadProperties(ref reader);
                    break;
                case "subs":
                    Expect(ref reader, JsonTokenType.StartArray, alreadyRead: true);
                    while (Next(ref reader, JsonTokenType.String))
                    {
                        subscriptions.Add(reader.GetString()!);
                    }

                    break;
                default:
                    reader.Skip();
                    break;
            }
        }

        if (payloadStart >= 0)
        {
            payload = line[payloadStart..payloadEnd].ToArray();
        }
        else if (payloadIsString && encoding == "base64")
        {
            payload = Convert.FromBase64String(System.Text.Encoding.UTF8.GetString(payload));
        }

        return new RecordingEntry
        {
            Timestamp = timestamp,
            Connection = connection,
            Topic = topic,
            Qos = qos,
            Retain = retain,
            Encoding = encoding,
            Payload = payload,
            Properties = properties,
            Subscriptions = subscriptions,
        };
    }

    /// <summary>Reads a sidecar <c>.meta.json</c> file.</summary>
    public static RecordingFileInfo ReadSidecar(string path)
    {
        using JsonDocument doc = JsonDocument.Parse(File.ReadAllBytes(path));
        JsonElement root = doc.RootElement;
        return new RecordingFileInfo(
            root.GetProperty(SidecarFields.File).GetString()!,
            root.GetProperty(SidecarFields.First).GetDateTime().ToUniversalTime(),
            root.GetProperty(SidecarFields.Last).GetDateTime().ToUniversalTime(),
            root.GetProperty(SidecarFields.Count).GetInt64(),
            root.GetProperty(SidecarFields.Bytes).GetInt64(),
            [.. root.GetProperty(SidecarFields.Topics).EnumerateArray().Select(t => t.GetString()!)]);
    }

    /// <summary>Reads the original filter of a per-subscription folder.</summary>
    public static string ReadSubscriptionFilter(string subscriptionFolder)
    {
        using JsonDocument doc = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(subscriptionFolder, PerSubscriptionRecordingSink.SubscriptionFileName)));
        return doc.RootElement.GetProperty("filter").GetString()!;
    }

    /// <summary>Data files of a per-subscription folder, in write order (numbers may exceed 6 digits).</summary>
    public static IReadOnlyList<string> GetDataFiles(string subscriptionFolder) =>
        [.. Directory.EnumerateFiles(subscriptionFolder, "*.jsonl").OrderBy(f => f.Length).ThenBy(f => f, StringComparer.Ordinal)];

    /// <summary>The unescaped UTF-8 bytes of the current string token.</summary>
    private static byte[] ReadUnescapedUtf8(ref Utf8JsonReader reader)
    {
        if (!reader.ValueIsEscaped)
        {
            return reader.ValueSpan.ToArray();
        }

        byte[] buffer = new byte[reader.ValueSpan.Length];
        int length = reader.CopyString(buffer);
        return buffer[..length];
    }

    private static byte[] ReadProperties(ref Utf8JsonReader reader)
    {
        ReusableBufferWriter output = new ReusableBufferWriter();
        MessagePropertyWriter writer = new MessagePropertyWriter(output);
        while (Next(ref reader, JsonTokenType.PropertyName))
        {
            string? name = reader.GetString();
            reader.Read();
            switch (name)
            {
                case "contentType":
                    writer.WriteString(MessagePropertyKind.ContentType, reader.GetString());
                    break;
                case "responseTopic":
                    writer.WriteString(MessagePropertyKind.ResponseTopic, reader.GetString());
                    break;
                case "correlationData":
                    writer.WriteBytes(MessagePropertyKind.CorrelationData, reader.GetBytesFromBase64());
                    break;
                case "messageExpiryInterval":
                    writer.WriteUInt32(MessagePropertyKind.MessageExpiryInterval, reader.GetUInt32());
                    break;
                case "payloadFormatIndicator":
                    writer.WriteByte(MessagePropertyKind.PayloadFormatIndicator, reader.GetByte());
                    break;
                case "userProperties":
                    while (Next(ref reader, JsonTokenType.StartArray))
                    {
                        reader.Read();
                        string key = reader.GetString()!;
                        reader.Read();
                        string value = reader.GetString()!;
                        reader.Read();
                        writer.WriteUserProperty(key, value);
                    }

                    break;
                case "subscriptionIdentifiers":
                    while (Next(ref reader, JsonTokenType.Number))
                    {
                        writer.WriteUInt32(MessagePropertyKind.SubscriptionIdentifier, reader.GetUInt32());
                    }

                    break;
                default:
                    reader.Skip();
                    break;
            }
        }

        return output.WrittenSpan.ToArray();
    }

    /// <summary>
    /// Reads the next token and checks its type. Lines are complete JSON values, so
    /// <see cref="Utf8JsonReader.Read"/> throws on truncated input instead of returning false.
    /// </summary>
    private static bool Next(ref Utf8JsonReader reader, JsonTokenType type)
    {
        reader.Read();
        return reader.TokenType == type;
    }

    private static void Expect(ref Utf8JsonReader reader, JsonTokenType type, bool alreadyRead = false)
    {
        if (!alreadyRead)
        {
            reader.Read();
        }

        if (reader.TokenType != type)
        {
            throw new JsonException($"Expected {type} in recording line.");
        }
    }
}
