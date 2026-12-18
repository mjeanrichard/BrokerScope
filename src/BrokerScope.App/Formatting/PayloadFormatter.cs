using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using BrokerScope.Core.Messages;

namespace BrokerScope.App.Formatting;

/// <summary>Full payload display: JSON pretty-printed, UTF-8 text, otherwise hex dump.</summary>
public static class PayloadFormatter
{
    /// <summary>Larger JSON payloads are shown as plain text.</summary>
    public const int MaxPrettyJsonBytes = 1024 * 1024;

    /// <summary>Text display limit.</summary>
    public const int MaxTextBytes = 256 * 1024;

    /// <summary>Hex display limit.</summary>
    public const int MaxHexBytes = 16 * 1024;

    private static readonly JsonWriterOptions s_writerOptions = new()
    {
        Indented = true,
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        MaxDepth = PayloadClassifier.MaxJsonDepth,
    };

    public static (PayloadKind Kind, string Text) Format(ReadOnlySpan<byte> payload)
    {
        PayloadKind kind = PayloadClassifier.Classify(payload);
        return kind switch
        {
            PayloadKind.Json when payload.Length <= MaxPrettyJsonBytes => (kind, PrettyJson(payload)),
            PayloadKind.Binary => (kind, HexDump(payload)),
            _ => (kind, Text(payload)),
        };
    }

    private static string PrettyJson(ReadOnlySpan<byte> payload)
    {
        using MemoryStream output = new MemoryStream(payload.Length * 2);
        using (Utf8JsonWriter writer = new Utf8JsonWriter(output, s_writerOptions))
        {
            using JsonDocument document = JsonDocument.Parse(payload.ToArray(), new JsonDocumentOptions { MaxDepth = PayloadClassifier.MaxJsonDepth });
            document.WriteTo(writer);
        }

        return Encoding.UTF8.GetString(output.GetBuffer(), 0, (int)output.Length);
    }

    private static string Text(ReadOnlySpan<byte> payload)
    {
        if (payload.Length <= MaxTextBytes)
        {
            return Encoding.UTF8.GetString(payload);
        }

        return Encoding.UTF8.GetString(payload[..MaxTextBytes]) + Truncated(payload.Length, MaxTextBytes);
    }

    private static string HexDump(ReadOnlySpan<byte> payload)
    {
        int length = Math.Min(payload.Length, MaxHexBytes);
        StringBuilder sb = new StringBuilder(((length / 16) + 1) * 76);
        for (int offset = 0; offset < length; offset += 16)
        {
            ReadOnlySpan<byte> line = payload.Slice(offset, Math.Min(16, length - offset));
            sb.Append(offset.ToString("X8", CultureInfo.InvariantCulture)).Append("  ");
            for (int i = 0; i < 16; i++)
            {
                if (i < line.Length)
                {
                    sb.Append(line[i].ToString("X2", CultureInfo.InvariantCulture)).Append(' ');
                }
                else
                {
                    sb.Append("   ");
                }

                if (i == 7)
                {
                    sb.Append(' ');
                }
            }

            sb.Append(' ');
            foreach (byte b in line)
            {
                sb.Append(b is >= 0x20 and < 0x7F ? (char)b : '.');
            }

            sb.Append('\n');
        }

        if (payload.Length > length)
        {
            sb.Append(Truncated(payload.Length, length));
        }

        return sb.ToString();
    }

    private static string Truncated(int total, int shown) =>
        string.Create(CultureInfo.CurrentCulture, $"\n… ({Formatting.Format.Bytes(total - shown)} more not shown)");
}
