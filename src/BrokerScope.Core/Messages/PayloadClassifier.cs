using System.Text.Json;
using System.Text.Unicode;

namespace BrokerScope.Core.Messages;

public enum PayloadKind : byte
{
    /// <summary>Valid UTF-8 text (also used for empty payloads).</summary>
    Text = 0,

    /// <summary>Valid JSON object or array.</summary>
    Json = 1,

    /// <summary>Not valid UTF-8.</summary>
    Binary = 2,
}

/// <summary>Detects how a payload should be displayed / stored. Allocation-free for valid input.</summary>
public static class PayloadClassifier
{
    /// <summary>Deepest nesting accepted as JSON (deeper payloads are stored as text).</summary>
    public const int MaxJsonDepth = 256;

    private static readonly JsonReaderOptions s_readerOptions = new() { MaxDepth = MaxJsonDepth };

    public static PayloadKind Classify(ReadOnlySpan<byte> payload)
    {
        if (!Utf8.IsValid(payload))
        {
            return PayloadKind.Binary;
        }

        return LooksLikeJsonContainer(payload) && IsValidJson(payload) ? PayloadKind.Json : PayloadKind.Text;
    }

    /// <summary>Cheap pre-check: first/last non-whitespace bytes are matching brackets.</summary>
    private static bool LooksLikeJsonContainer(ReadOnlySpan<byte> payload)
    {
        ReadOnlySpan<byte> trimmed = payload.Trim(" \t\r\n"u8);
        if (trimmed.Length < 2)
        {
            return false;
        }

        return (trimmed[0], trimmed[^1]) is ((byte)'{', (byte)'}') or ((byte)'[', (byte)']');
    }

    private static bool IsValidJson(ReadOnlySpan<byte> payload)
    {
        Utf8JsonReader reader = new Utf8JsonReader(payload, s_readerOptions);
        try
        {
            while (reader.Read())
            {
            }

            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }
}
