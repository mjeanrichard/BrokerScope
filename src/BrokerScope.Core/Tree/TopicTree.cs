using System.Runtime.InteropServices;
using BrokerScope.Core.Memory;

namespace BrokerScope.Core.Tree;

/// <summary>
/// Topic hierarchy for all connections. Each connection has a root node; every
/// topic level is a node. Nodes live in struct arrays and allocate no strings:
/// a node's path is a prefix of a topic string that was received anyway
/// (<c>Source[..PathLength]</c>), and lookup uses an open-addressing index of
/// node ids instead of a dictionary. Payload previews are only stored for
/// nodes that received messages.
/// Records per node: own message count, subtree count, last timestamps and a
/// short payload preview. Changed nodes are queued for the UI
/// (<see cref="DrainChanges"/>). Not thread-safe; the pipeline serializes access.
/// </summary>
public sealed class TopicTree
{
    /// <summary>Node id meaning "no node".</summary>
    public const int None = -1;

    public const int MaxPreviewBytes = 1024;

    private const int InitialBuckets = 1024;

    private readonly ChunkedArray<Node> _nodes = new();
    private readonly ChunkedArray<byte> _previews = new();
    private readonly List<int> _roots = [];
    private readonly List<int> _changed = [];

    /// <summary>Path index: node id + 1 per bucket, 0 = empty. Load factor at most 0.5.</summary>
    private int[] _buckets = new int[InitialBuckets];
    private int _indexed;
    private int _previewSlots;

    /// <param name="previewBytes">Payload preview bytes kept per topic: 0 or a power of two up to 1024.</param>
    public TopicTree(int previewBytes = 64)
    {
        if (previewBytes < 0 || previewBytes > MaxPreviewBytes || (previewBytes & (previewBytes - 1)) != 0)
        {
            throw new ArgumentOutOfRangeException(nameof(previewBytes), "Must be 0 or a power of two up to 1024.");
        }

        PreviewBytes = previewBytes;
    }

    /// <summary>Maximum stored preview length per node.</summary>
    public int PreviewBytes { get; }

    public int NodeCount { get; private set; }

    /// <summary>Number of distinct topics that received at least one message.</summary>
    public int TopicCount { get; private set; }

    public int ConnectionCount => _roots.Count;

    /// <summary>Root node id of a connection.</summary>
    public int GetRoot(int connectionIndex) => _roots[connectionIndex];

    /// <summary>Adds a connection root; returns the connection index.</summary>
    public int AddConnection(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        _roots.Add(NewNode(name, name.Length, None, _roots.Count));
        return _roots.Count - 1;
    }

    /// <summary>Finds or creates the node for <paramref name="topic"/>. No allocation if it exists.</summary>
    public int GetOrAddTopic(int connectionIndex, string topic)
    {
        ArgumentNullException.ThrowIfNull(topic);
        int id = Find(connectionIndex, topic);
        return id != None ? id : AddTopic(connectionIndex, topic);
    }

    /// <summary>Finds an existing node by connection and topic path.</summary>
    public int Find(int connectionIndex, ReadOnlySpan<char> topic)
    {
        int[] buckets = _buckets;
        int mask = buckets.Length - 1;
        for (int i = string.GetHashCode(topic) & mask; ; i = (i + 1) & mask)
        {
            int entry = buckets[i];
            if (entry == 0)
            {
                return None;
            }

            ref Node node = ref _nodes[entry - 1];
            if (node.Connection == connectionIndex && topic.SequenceEqual(node.Source.AsSpan(0, node.PathLength)))
            {
                return entry - 1;
            }
        }
    }

    /// <summary>Records a message on a topic node and its ancestors.</summary>
    public void RecordMessage(int nodeId, long timestampTicks, ReadOnlySpan<byte> payload)
    {
        ref Node node = ref _nodes[nodeId];
        if (node.OwnCount == 0)
        {
            TopicCount++;
        }

        node.OwnCount++;
        node.LastTicks = timestampTicks;
        node.LastPayloadLength = payload.Length;

        if (PreviewBytes > 0)
        {
            if (node.PreviewSlot < 0)
            {
                node.PreviewSlot = _previewSlots++;
                _previews.EnsureCapacity((long)_previewSlots * PreviewBytes);
            }

            ReadOnlySpan<byte> preview = payload[..Math.Min(payload.Length, PreviewBytes)];
            preview.CopyTo(GetPreviewSlot(node.PreviewSlot));
            node.PreviewLength = (ushort)preview.Length;
        }

        int id = nodeId;
        while (id != None)
        {
            ref Node n = ref _nodes[id];
            n.SubtreeCount++;
            n.SubtreeLastTicks = timestampTicks;
            if (!n.Changed)
            {
                n.Changed = true;
                _changed.Add(id);
            }

            id = n.Parent;
        }
    }

    /// <summary>
    /// Forgets the messages recorded on one node (not its descendants): resets its
    /// counts and preview and subtracts them from its ancestors.
    /// </summary>
    public void ClearMessages(int nodeId)
    {
        ref Node node = ref _nodes[nodeId];
        long cleared = node.OwnCount;
        if (cleared == 0)
        {
            return;
        }

        TopicCount--;
        node.OwnCount = 0;
        node.LastTicks = 0;
        node.LastPayloadLength = 0;
        node.PreviewLength = 0;

        for (int id = nodeId; id != None; id = _nodes[id].Parent)
        {
            ref Node n = ref _nodes[id];
            n.SubtreeCount -= cleared;
            if (!n.Changed)
            {
                n.Changed = true;
                _changed.Add(id);
            }
        }
    }

    /// <summary>Moves ids of nodes changed since the last drain into <paramref name="target"/>.</summary>
    public void DrainChanges(List<int> target)
    {
        ArgumentNullException.ThrowIfNull(target);
        foreach (int id in CollectionsMarshal.AsSpan(_changed))
        {
            _nodes[id].Changed = false;
        }

        target.AddRange(_changed);
        _changed.Clear();
    }

    public int PendingChangeCount => _changed.Count;

    // ---- node accessors (for UI and tests) ----

    /// <summary>Full topic path of a node (allocates for intermediate nodes).</summary>
    public string GetPath(int id)
    {
        ref Node node = ref _nodes[id];
        return node.PathLength == node.Source.Length ? node.Source : node.Source[..node.PathLength];
    }

    public ReadOnlySpan<char> GetPathSpan(int id)
    {
        ref Node node = ref _nodes[id];
        return node.Source.AsSpan(0, node.PathLength);
    }

    /// <summary>Last topic level (connection name for roots).</summary>
    public ReadOnlySpan<char> GetName(int id)
    {
        ReadOnlySpan<char> path = GetPathSpan(id);
        if (_nodes[id].Parent == None)
        {
            return path;
        }

        return path[(path.LastIndexOf('/') + 1)..];
    }

    public int GetParent(int id) => _nodes[id].Parent;

    public int GetFirstChild(int id) => _nodes[id].FirstChild;

    public int GetNextSibling(int id) => _nodes[id].NextSibling;

    public int GetChildCount(int id) => _nodes[id].ChildCount;

    public int GetConnectionIndex(int id) => _nodes[id].Connection;

    public long GetOwnCount(int id) => _nodes[id].OwnCount;

    /// <summary>Messages on this node plus all descendants.</summary>
    public long GetSubtreeCount(int id) => _nodes[id].SubtreeCount;

    public long GetLastTicks(int id) => _nodes[id].LastTicks;

    public long GetSubtreeLastTicks(int id) => _nodes[id].SubtreeLastTicks;

    public int GetLastPayloadLength(int id) => _nodes[id].LastPayloadLength;

    public ReadOnlySpan<byte> GetPreview(int id)
    {
        ref Node node = ref _nodes[id];
        return node.PreviewSlot < 0 ? [] : GetPreviewSlot(node.PreviewSlot)[..node.PreviewLength];
    }

    /// <summary>Cached subscription match mask of a node, valid for <paramref name="version"/>.</summary>
    internal bool TryGetSubscriptionMask(int id, int version, out ulong mask)
    {
        ref Node node = ref _nodes[id];
        mask = node.SubscriptionMask;
        return node.SubscriptionVersion == version;
    }

    internal void SetSubscriptionMask(int id, int version, ulong mask)
    {
        ref Node node = ref _nodes[id];
        node.SubscriptionVersion = version;
        node.SubscriptionMask = mask;
    }

    // Preview size is a power of two <= chunk size, so a slot never crosses a chunk boundary.
    private Span<byte> GetPreviewSlot(int slot) =>
        MemoryMarshal.CreateSpan(ref _previews[(long)slot * PreviewBytes], PreviewBytes);

    private int AddTopic(int connectionIndex, string topic)
    {
        // Find the deepest existing ancestor without allocating, then create the rest.
        int parent = _roots[connectionIndex];
        int levelStart = 0;
        int searchEnd = topic.Length;
        while (true)
        {
            int slash = topic.AsSpan(0, searchEnd).LastIndexOf('/');
            if (slash < 0)
            {
                break;
            }

            int existing = Find(connectionIndex, topic.AsSpan(0, slash));
            if (existing != None)
            {
                parent = existing;
                levelStart = slash + 1;
                break;
            }

            searchEnd = slash;
        }

        // New nodes reference prefixes of this topic string: no substrings are allocated.
        while (true)
        {
            int slash = topic.IndexOf('/', levelStart);
            int length = slash < 0 ? topic.Length : slash;
            int id = NewNode(topic, length, parent, connectionIndex);
            Index(id);
            if (slash < 0)
            {
                return id;
            }

            parent = id;
            levelStart = slash + 1;
        }
    }

    private void Index(int id)
    {
        if ((_indexed + 1) * 2 > _buckets.Length)
        {
            int[] old = _buckets;
            _buckets = new int[old.Length * 2];
            foreach (int entry in old)
            {
                if (entry != 0)
                {
                    Insert(entry - 1);
                }
            }
        }

        Insert(id);
        _indexed++;
    }

    private void Insert(int id)
    {
        int mask = _buckets.Length - 1;
        int i = string.GetHashCode(GetPathSpan(id)) & mask;
        while (_buckets[i] != 0)
        {
            i = (i + 1) & mask;
        }

        _buckets[i] = id + 1;
    }

    private int NewNode(string source, int pathLength, int parent, int connection)
    {
        int id = NodeCount;
        _nodes.EnsureCapacity(id + 1);
        _nodes[id] = new Node
        {
            Source = source,
            PathLength = pathLength,
            Parent = parent,
            FirstChild = None,
            NextSibling = None,
            Connection = connection,
            PreviewSlot = -1,
        };

        if (parent != None)
        {
            ref Node p = ref _nodes[parent];
            _nodes[id].NextSibling = p.FirstChild;
            p.FirstChild = id;
            p.ChildCount++;
        }

        NodeCount++;
        return id;
    }

    private struct Node
    {
        /// <summary>A topic string whose first <see cref="PathLength"/> chars are this node's path.</summary>
        public string Source;
        public long OwnCount;
        public long SubtreeCount;
        public long LastTicks;
        public long SubtreeLastTicks;
        public ulong SubscriptionMask;
        public int PathLength;
        public int Parent;
        public int FirstChild;
        public int NextSibling;
        public int ChildCount;
        public int Connection;
        public int LastPayloadLength;
        public int SubscriptionVersion;
        public int PreviewSlot;
        public ushort PreviewLength;
        public bool Changed;
    }
}
