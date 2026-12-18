using System.Globalization;
using System.Text;

namespace BrokerScope.App.Formatting;

/// <summary>Small display helpers.</summary>
public static class Format
{
    public static string Count(long value) => value.ToString("N0", CultureInfo.CurrentCulture);

    public static string Bytes(long value) => value switch
    {
        < 1024 => string.Create(CultureInfo.CurrentCulture, $"{value} B"),
        < 1024 * 1024 => string.Create(CultureInfo.CurrentCulture, $"{value / 1024.0:0.#} KB"),
        < 1024L * 1024 * 1024 => string.Create(CultureInfo.CurrentCulture, $"{value / (1024.0 * 1024):0.#} MB"),
        _ => string.Create(CultureInfo.CurrentCulture, $"{value / (1024.0 * 1024 * 1024):0.##} GB"),
    };

    /// <summary>Local time of day for UTC ticks; empty for 0.</summary>
    public static string Time(long utcTicks, bool milliseconds = false) => utcTicks == 0
        ? ""
        : new DateTime(utcTicks, DateTimeKind.Utc).ToLocalTime().ToString(milliseconds ? "HH:mm:ss.fff" : "HH:mm:ss", CultureInfo.CurrentCulture);

    /// <summary>
    /// One-line preview of a (possibly truncated) payload: UTF-8 text with control
    /// characters replaced, or hex bytes if it is not text.
    /// </summary>
    public static string Preview(ReadOnlySpan<byte> bytes, bool truncated, int maxChars = 200)
    {
        if (bytes.IsEmpty)
        {
            return truncated ? "…" : "";
        }

        string text = Encoding.UTF8.GetString(bytes);
        int replacement = text.IndexOf('\uFFFD', StringComparison.Ordinal);

        // A multi-byte character cut off at the end of a preview still counts as text.
        if (replacement >= 0 && replacement < text.Length - 3)
        {
            return Hex(bytes[..Math.Min(bytes.Length, 16)]) + (truncated || bytes.Length > 16 ? " …" : "");
        }

        StringBuilder sb = new StringBuilder(Math.Min(text.Length, maxChars) + 1);
        bool lastWasSpace = false;
        foreach (char c in text)
        {
            if (sb.Length >= maxChars)
            {
                truncated = true;
                break;
            }

            if (char.IsControl(c) || char.IsWhiteSpace(c))
            {
                if (!lastWasSpace)
                {
                    sb.Append(' ');
                }

                lastWasSpace = true;
                continue;
            }

            sb.Append(c);
            lastWasSpace = false;
        }

        if (truncated)
        {
            sb.Append('…');
        }

        return sb.ToString();
    }

    private static string Hex(ReadOnlySpan<byte> bytes)
    {
        StringBuilder sb = new StringBuilder(bytes.Length * 3);
        foreach (byte b in bytes)
        {
            if (sb.Length > 0)
            {
                sb.Append(' ');
            }

            sb.Append(b.ToString("X2", CultureInfo.InvariantCulture));
        }

        return sb.ToString();
    }
}
