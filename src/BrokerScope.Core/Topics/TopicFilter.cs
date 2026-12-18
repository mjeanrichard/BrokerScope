namespace BrokerScope.Core.Topics;

/// <summary>MQTT topic filter validation and matching. Allocation-free.</summary>
public static class TopicFilter
{
    private const string SharePrefix = "$share/";

    /// <summary>
    /// Validates a subscription filter, including <c>$share/{group}/{filter}</c>.
    /// </summary>
    public static bool IsValid(ReadOnlySpan<char> filter)
    {
        if (filter.StartsWith(SharePrefix, StringComparison.Ordinal))
        {
            ReadOnlySpan<char> rest = filter[SharePrefix.Length..];
            int slash = rest.IndexOf('/');
            if (slash <= 0 || rest[..slash].ContainsAny('+', '#'))
            {
                return false;
            }

            filter = rest[(slash + 1)..];
        }

        if (filter.IsEmpty || filter.Contains('\0'))
        {
            return false;
        }

        int pos = 0;
        while (true)
        {
            ReadOnlySpan<char> level = NextLevel(filter, ref pos, out bool more);
            if (level.Contains('#') && (level.Length != 1 || more))
            {
                return false;
            }

            if (level.Contains('+') && level.Length != 1)
            {
                return false;
            }

            if (!more)
            {
                return true;
            }
        }
    }

    /// <summary>Returns the part of a filter used for matching (strips <c>$share/{group}/</c>).</summary>
    public static ReadOnlySpan<char> GetMatchPart(ReadOnlySpan<char> filter)
    {
        if (!filter.StartsWith(SharePrefix, StringComparison.Ordinal))
        {
            return filter;
        }

        ReadOnlySpan<char> rest = filter[SharePrefix.Length..];
        int slash = rest.IndexOf('/');
        return slash < 0 ? [] : rest[(slash + 1)..];
    }

    /// <summary>
    /// True if <paramref name="topic"/> matches <paramref name="filter"/> (a filter
    /// as returned by <see cref="GetMatchPart"/>). Topics starting with <c>$</c> are
    /// not matched by filters starting with a wildcard (MQTT 4.7.2).
    /// </summary>
    public static bool Matches(ReadOnlySpan<char> filter, ReadOnlySpan<char> topic)
    {
        if (filter.IsEmpty)
        {
            return false;
        }

        if (!topic.IsEmpty && topic[0] == '$' && (filter[0] == '+' || filter[0] == '#'))
        {
            return false;
        }

        int fPos = 0;
        int tPos = 0;
        while (true)
        {
            ReadOnlySpan<char> fLevel = NextLevel(filter, ref fPos, out bool fMore);
            if (fLevel is "#")
            {
                return true;
            }

            ReadOnlySpan<char> tLevel = NextLevel(topic, ref tPos, out bool tMore);
            if (fLevel is not "+" && !fLevel.SequenceEqual(tLevel))
            {
                return false;
            }

            if (!fMore)
            {
                return !tMore;
            }

            if (!tMore)
            {
                // "a/#" also matches "a" (parent level).
                return filter[fPos..] is "#";
            }
        }
    }

    private static ReadOnlySpan<char> NextLevel(ReadOnlySpan<char> s, ref int pos, out bool more)
    {
        ReadOnlySpan<char> rest = s[pos..];
        int slash = rest.IndexOf('/');
        if (slash < 0)
        {
            pos = s.Length;
            more = false;
            return rest;
        }

        pos += slash + 1;
        more = true;
        return rest[..slash];
    }
}
