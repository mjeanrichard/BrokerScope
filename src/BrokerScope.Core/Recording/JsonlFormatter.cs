using System.Text.Encodings.Web;
using System.Text.Json;
using BrokerScope.Core.Memory;
using BrokerScope.Core.Messages;

namespace BrokerScope.Core.Recording;

/// <summary>
/// Formats a message as one JSON line (JSONL). Reuses its buffer and writer, so
/// formatting allocates nothing after warm-up.
/// <code>{"t":"2026-12-17T10:15:30.1234567Z","c":"conn","topic":"a/b","qos":1,"retain":false,"enc":"utf8","payload":"21.5","props":{...},"subs":["a/#"]}</code>
/// <c>enc</c> is <c>json</c> (payload embedded as JSON, byte-exact), <c>utf8</c>
/// (JSON string) or <c>base64</c>.
/// </summary>
internal sealed class JsonlFormatter : IDisposable
{
    internal static readonly JsonEncodedText Timestamp = JsonEncodedText.Encode("t");
    internal static readonly JsonEncodedText Connection = JsonEncodedText.Encode("c");
    internal static readonly JsonEncodedText Topic = JsonEncodedText.Encode("topic");
    internal static readonly JsonEncodedText Qos = JsonEncodedText.Encode("qos");
    internal static readonly JsonEncodedText Retain = JsonEncodedText.Encode("retain");
    internal static readonly JsonEncodedText Encoding = JsonEncodedText.Encode("enc");
    internal static readonly JsonEncodedText Payload = JsonEncodedText.Encode("payload");
    internal static readonly JsonEncodedText Props = JsonEncodedText.Encode("props");
    internal static readonly JsonEncodedText Subs = JsonEncodedText.Encode("subs");
    internal static readonly JsonEncodedText EncUtf8 = JsonEncodedText.Encode("utf8");
    internal static readonly JsonEncodedText EncJson = JsonEncodedText.Encode("json");
    internal static readonly JsonEncodedText EncBase64 = JsonEncodedText.Encode("base64");
    internal static readonly JsonEncodedText ContentType = JsonEncodedText.Encode("contentType");
    internal static readonly JsonEncodedText ResponseTopic = JsonEncodedText.Encode("responseTopic");
    internal static readonly JsonEncodedText CorrelationData = JsonEncodedText.Encode("correlationData");
    internal static readonly JsonEncodedText MessageExpiry = JsonEncodedText.Encode("messageExpiryInterval");
    internal static readonly JsonEncodedText PayloadFormat = JsonEncodedText.Encode("payloadFormatIndicator");
    internal static readonly JsonEncodedText UserProperties = JsonEncodedText.Encode("userProperties");
    internal static readonly JsonEncodedText SubscriptionIds = JsonEncodedText.Encode("subscriptionIdentifiers");

    internal static readonly JsonWriterOptions WriterOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        SkipValidation = true,
        Indented = false,
    };

    private readonly ReusableBufferWriter _buffer = new(4096);
    private readonly Utf8JsonWriter _writer;

    public JsonlFormatter() => _writer = new Utf8JsonWriter(_buffer, WriterOptions);

    public void Dispose() => _writer.Dispose();

    /// <summary>Formats <paramref name="message"/>; the returned line ends with '\n'.</summary>
    public ReadOnlySpan<byte> Format(in RecordedMessage message, bool includeSubscriptions)
    {
        _buffer.Clear();
        _writer.Reset(_buffer);
        Utf8JsonWriter w = _writer;

        w.WriteStartObject();
        w.WriteString(Timestamp, new DateTime(message.TimestampTicks, DateTimeKind.Utc));
        w.WriteString(Connection, message.ConnectionName);
        w.WriteString(Topic, message.Topic);
        w.WriteNumber(Qos, message.Qos);
        w.WriteBoolean(Retain, message.Retain);
        WritePayload(w, message.Payload, message.PayloadKind);

        if (!message.Properties.IsEmpty)
        {
            w.WritePropertyName(Props);
            WriteProperties(w, message.Properties);
        }

        if (includeSubscriptions && message.SubscriptionMask != 0)
        {
            w.WriteStartArray(Subs);
            ulong mask = message.SubscriptionMask;
            IReadOnlyList<string?> slots = message.Subscriptions.Slots;
            while (mask != 0)
            {
                int slot = System.Numerics.BitOperations.TrailingZeroCount(mask);
                w.WriteStringValue(slots[slot]);
                mask &= mask - 1;
            }

            w.WriteEndArray();
        }

        w.WriteEndObject();
        w.Flush();
        _buffer.GetSpan(1)[0] = (byte)'\n';
        _buffer.Advance(1);
        return _buffer.WrittenSpan;
    }

    private static void WritePayload(Utf8JsonWriter w, ReadOnlySpan<byte> payload, PayloadKind kind)
    {
        switch (kind)
        {
            case PayloadKind.Json when CanEmbedRaw(payload):
                w.WriteString(Encoding, EncJson);
                w.WritePropertyName(Payload);
                w.WriteRawValue(payload, skipInputValidation: true);
                break;
            case PayloadKind.Binary:
                w.WriteString(Encoding, EncBase64);
                w.WriteBase64String(Payload, payload);
                break;
            default:
                w.WriteString(Encoding, EncUtf8);
                w.WriteString(Payload, payload);
                break;
        }
    }

    /// <summary>Raw embedding must keep the line single-line and the bytes exact on read-back.</summary>
    private static bool CanEmbedRaw(ReadOnlySpan<byte> json) =>
        json.IndexOfAny((byte)'\r', (byte)'\n') < 0 && json.Trim(" \t"u8).Length == json.Length;

    private static void WriteProperties(Utf8JsonWriter w, ReadOnlySpan<byte> blob)
    {
        w.WriteStartObject();
        bool hasUser = false;
        bool hasSubIds = false;
        MessagePropertyReader reader = new MessagePropertyReader(blob);
        while (reader.MoveNext())
        {
            switch (reader.Kind)
            {
                case MessagePropertyKind.ContentType:
                    w.WriteString(ContentType, reader.Value);
                    break;
                case MessagePropertyKind.ResponseTopic:
                    w.WriteString(ResponseTopic, reader.Value);
                    break;
                case MessagePropertyKind.CorrelationData:
                    w.WriteBase64String(CorrelationData, reader.Value);
                    break;
                case MessagePropertyKind.MessageExpiryInterval:
                    w.WriteNumber(MessageExpiry, reader.UInt32Value);
                    break;
                case MessagePropertyKind.PayloadFormatIndicator:
                    w.WriteNumber(PayloadFormat, reader.UInt32Value);
                    break;
                case MessagePropertyKind.UserProperty:
                    hasUser = true;
                    break;
                case MessagePropertyKind.SubscriptionIdentifier:
                    hasSubIds = true;
                    break;
                default:
                    // Unknown kinds are ignored (forward compatibility).
                    break;
            }
        }

        if (hasUser)
        {
            w.WriteStartArray(UserProperties);
            reader = new MessagePropertyReader(blob);
            while (reader.MoveNext())
            {
                if (reader.Kind == MessagePropertyKind.UserProperty)
                {
                    w.WriteStartArray();
                    w.WriteStringValue(reader.Name);
                    w.WriteStringValue(reader.Value);
                    w.WriteEndArray();
                }
            }

            w.WriteEndArray();
        }

        if (hasSubIds)
        {
            w.WriteStartArray(SubscriptionIds);
            reader = new MessagePropertyReader(blob);
            while (reader.MoveNext())
            {
                if (reader.Kind == MessagePropertyKind.SubscriptionIdentifier)
                {
                    w.WriteNumberValue(reader.UInt32Value);
                }
            }

            w.WriteEndArray();
        }

        w.WriteEndObject();
    }
}
