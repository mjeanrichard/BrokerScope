using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace BrokerScope.Core.Recording;

/// <summary>
/// Turns topic filters and connection names into safe, readable, reversible
/// folder names: characters special to MQTT or file systems are written as
/// <c>%XX</c> (UTF-8 bytes), e.g. <c>plant/#</c> → <c>plant%2F%23</c>. Names longer than
/// <see cref="MaxLength"/> UTF-8 bytes are truncated (never inside an escape or
/// character) and get a hash suffix after <c>~</c>.
/// </summary>
public static class FolderName
{
    /// <summary>Longer encodings (in UTF-8 bytes; file systems allow 255) are truncated and suffixed with a hash.</summary>
    public const int MaxLength = 120;

    private const int HashSuffixLength = 17; // "~" + 16 hex digits

    private static readonly string[] s_reserved =
    [
        "CON", "PRN", "AUX", "NUL",
        "COM0", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
        "LPT0", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    ];

    public static string Encode(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        StringBuilder sb = new StringBuilder(value.Length + 8);
        Span<byte> utf8 = stackalloc byte[4];
        int bytes = 0;
        int cut = 0; // length of the longest prefix that leaves room for the hash suffix
        for (int i = 0; i < value.Length; i++)
        {
            if (bytes <= MaxLength - HashSuffixLength)
            {
                cut = sb.Length;
            }

            char c = value[i];
            bool isLast = i == value.Length - 1;
            if (MustEscape(c, isFirst: i == 0, isLast) || (i == 0 && IsReservedName(value)))
            {
                int length = char.IsSurrogatePair(value, i)
                    ? Encoding.UTF8.GetBytes(value.AsSpan(i++, 2), utf8)
                    : Encoding.UTF8.GetBytes(value.AsSpan(i, 1), utf8);
                foreach (byte b in utf8[..length])
                {
                    sb.Append('%').Append(b.ToString("X2", CultureInfo.InvariantCulture));
                }

                bytes += length * 3;
            }
            else
            {
                sb.Append(c); // never a surrogate (escaped above)
                bytes += Encoding.UTF8.GetByteCount(new ReadOnlySpan<char>(in c));
            }
        }

        if (sb.Length == 0)
        {
            return "%";
        }

        if (bytes <= MaxLength)
        {
            return sb.ToString();
        }

        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(value));
        return $"{sb.ToString(0, cut)}~{Convert.ToHexStringLower(hash.AsSpan(0, 8))}";
    }

    /// <summary>Folder name for a recording: <c>yyyy-MM-dd_HHmmss_{connection}</c>.</summary>
    public static string ForRecording(DateTime startUtc, string connectionName) =>
        string.Create(CultureInfo.InvariantCulture, $"{startUtc:yyyy-MM-dd_HHmmss}_{Encode(connectionName)}");

    private static bool MustEscape(char c, bool isFirst, bool isLast) =>
        c is '/' or '\\' or '+' or '#' or '$' or '%' or ':' or '*' or '?' or '"' or '<' or '>' or '|' or '~'
        || char.IsControl(c)
        || char.IsSurrogate(c)
        || (isLast && c is '.' or ' ')
        || (isFirst && c is ' ');

    private static bool IsReservedName(string value)
    {
        ReadOnlySpan<char> stem = value.AsSpan();
        int dot = stem.IndexOf('.');
        if (dot >= 0)
        {
            stem = stem[..dot];
        }

        foreach (string reserved in s_reserved)
        {
            if (stem.Equals(reserved, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }
}
