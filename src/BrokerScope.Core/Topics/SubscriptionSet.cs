namespace BrokerScope.Core.Topics;

/// <summary>
/// Immutable snapshot of a connection's subscriptions. A new snapshot gets a
/// new <see cref="Version"/>; per-topic match results are cached against it.
/// Each subscription has a stable slot (bit position in a match mask).
/// </summary>
public sealed class SubscriptionSet
{
    /// <summary>Maximum simultaneous subscriptions per connection (bits of a match mask).</summary>
    public const int MaxSubscriptions = 64;

    private static int s_nextVersion;

    private readonly string?[] _slots;

    private SubscriptionSet(string?[] slots, int version)
    {
        _slots = slots;
        Version = version;
    }

    public static SubscriptionSet Empty { get; } = new([], 0);

    /// <summary>Filters by slot; null entries are free slots.</summary>
    public IReadOnlyList<string?> Slots => _slots;

    public int Version { get; }

    /// <summary>
    /// Returns a set containing exactly <paramref name="filters"/>. Filters already
    /// present keep their slot, so recordings stay attached to the same stream.
    /// </summary>
    public SubscriptionSet With(IEnumerable<string> filters)
    {
        ArgumentNullException.ThrowIfNull(filters);
        List<string> wanted = new List<string>();
        foreach (string filter in filters)
        {
            if (!TopicFilter.IsValid(filter))
            {
                throw new ArgumentException($"Invalid topic filter '{filter}'.", nameof(filters));
            }

            if (!wanted.Contains(filter))
            {
                wanted.Add(filter);
            }
        }

        if (wanted.Count > MaxSubscriptions)
        {
            throw new ArgumentException($"At most {MaxSubscriptions} subscriptions are supported.", nameof(filters));
        }

        string?[] slots = new string?[MaxSubscriptions];
        int used = 0;
        for (int i = 0; i < _slots.Length; i++)
        {
            string? existing = _slots[i];
            if (existing is not null && wanted.Remove(existing))
            {
                slots[i] = existing;
                used = i + 1;
            }
        }

        int next = 0;
        foreach (string filter in wanted)
        {
            while (slots[next] is not null)
            {
                next++;
            }

            slots[next] = filter;
            used = Math.Max(used, next + 1);
        }

        Array.Resize(ref slots, used);
        return new SubscriptionSet(slots, Interlocked.Increment(ref s_nextVersion));
    }

    /// <summary>Bit mask of the slots whose filter matches <paramref name="topic"/>.</summary>
    public ulong Match(ReadOnlySpan<char> topic)
    {
        ulong mask = 0;
        string?[] slots = _slots;
        for (int i = 0; i < slots.Length; i++)
        {
            string? filter = slots[i];
            if (filter is not null && TopicFilter.Matches(TopicFilter.GetMatchPart(filter), topic))
            {
                mask |= 1UL << i;
            }
        }

        return mask;
    }
}
