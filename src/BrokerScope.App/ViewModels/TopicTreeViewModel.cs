using System.Diagnostics;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Tree;
using CommunityToolkit.Mvvm.ComponentModel;

namespace BrokerScope.App.ViewModels;

/// <summary>
/// Topic tree as a flattened, virtualized list: one row per visible node in
/// depth-first order, children sorted by name. Expanding inserts the children's
/// rows after the node, collapsing removes all rows below it. Connection roots
/// are top-level rows and start expanded.
/// </summary>
public sealed partial class TopicTreeViewModel : ObservableObject
{
    private static readonly Comparison<TopicRow> s_byName = (a, b) =>
    {
        int result = string.Compare(a.Name, b.Name, StringComparison.OrdinalIgnoreCase);
        return result != 0 ? result : string.CompareOrdinal(a.Name, b.Name);
    };

    private readonly IngestPipeline _pipeline;
    private readonly Dictionary<int, TopicRow> _visible = [];
    private readonly List<int> _changes = [];
    private readonly List<TopicRow> _dirty = [];
    private readonly Dictionary<TopicRow, List<TopicRow>> _pendingChildren = [];
    private readonly List<TopicRow> _pendingRoots = [];
    private readonly HashSet<TopicRow> _active = [];

    [ObservableProperty]
    private TopicRow? _selectedRow;

    public TopicTreeViewModel(IngestPipeline pipeline)
    {
        _pipeline = pipeline;
    }

    public RowList<TopicRow> Rows { get; } = [];

    /// <summary>Drains tree changes and captures changed rows; call under the pipeline lock.</summary>
    internal void Capture()
    {
        TopicTree tree = _pipeline.Tree;
        for (int i = 0; i < tree.ConnectionCount; i++)
        {
            int root = tree.GetRoot(i);
            if (!_visible.ContainsKey(root))
            {
                TopicRow row = CreateRow(tree, root, depth: 0);
                row.IsExpanded = true;
                _pendingRoots.Add(row);
                _pendingChildren[row] = CreateChildRows(tree, row);
            }
        }

        _changes.Clear();
        tree.DrainChanges(_changes);
        foreach (int id in _changes)
        {
            if (_visible.TryGetValue(id, out TopicRow? row))
            {
                row.Capture(tree);
                _dirty.Add(row);
                continue;
            }

            // New node: show it if its parent's children are visible.
            int parentId = tree.GetParent(id);
            if (parentId != TopicTree.None && _visible.TryGetValue(parentId, out TopicRow? parent) && parent.IsExpanded)
            {
                TopicRow child = CreateRow(tree, id, parent.Depth + 1);
                if (!_pendingChildren.TryGetValue(parent, out List<TopicRow>? list))
                {
                    _pendingChildren[parent] = list = [];
                }

                list.Add(child);
            }
        }
    }

    /// <summary>Applies captured changes to the rows (UI thread, outside the lock).</summary>
    internal void Apply()
    {
        if (_pendingRoots.Count > 0)
        {
            Rows.InsertRange(Rows.Count, _pendingRoots);
            _pendingRoots.Clear();
        }

        foreach ((TopicRow parent, List<TopicRow> children) in _pendingChildren)
        {
            children.Sort(s_byName);
            InsertChildren(parent, children);
        }

        _pendingChildren.Clear();
        foreach (TopicRow row in _dirty)
        {
            row.Apply();
        }

        _dirty.Clear();

        if (_active.Count > 0)
        {
            long now = Stopwatch.GetTimestamp();
            _active.RemoveWhere(row => row.ExpireActivity(now));
        }
    }

    internal void TrackActive(TopicRow row) => _active.Add(row);

    public void Toggle(TopicRow row)
    {
        ArgumentNullException.ThrowIfNull(row);
        if (row.IsExpanded)
        {
            Collapse(row);
        }
        else
        {
            Expand(row);
        }
    }

    public void Expand(TopicRow row)
    {
        ArgumentNullException.ThrowIfNull(row);
        if (row.IsExpanded || !row.HasChildren)
        {
            return;
        }

        List<TopicRow> children;
        lock (_pipeline.SyncRoot)
        {
            row.Capture(_pipeline.Tree);
            children = CreateChildRows(_pipeline.Tree, row);
        }

        row.IsExpanded = true;
        row.Apply();
        foreach (TopicRow child in children)
        {
            child.Apply();
        }

        children.Sort(s_byName);
        Rows.InsertRange(Rows.IndexOf(row) + 1, children);
    }

    public void Collapse(TopicRow row)
    {
        ArgumentNullException.ThrowIfNull(row);
        if (!row.IsExpanded)
        {
            return;
        }

        int index = Rows.IndexOf(row);
        int end = index + 1;
        while (end < Rows.Count && Rows[end].Depth > row.Depth)
        {
            _visible.Remove(Rows[end].NodeId);
            end++;
        }

        int selectedIndex = SelectedRow is null ? -1 : Rows.IndexOf(SelectedRow);
        bool selectionHidden = selectedIndex > index && selectedIndex < end;
        row.IsExpanded = false;
        Rows.RemoveRange(index + 1, end - index - 1);
        lock (_pipeline.SyncRoot)
        {
            row.Capture(_pipeline.Tree);
        }

        row.Apply();
        if (selectionHidden)
        {
            SelectedRow = row;
        }
    }

    /// <summary>Raised after messages were cleared, so dependent views can reload.</summary>
    public event EventHandler? MessagesCleared;

    /// <summary>Clears the messages of a node, optionally including all its descendants.</summary>
    public void ClearMessages(TopicRow row, bool includeDescendants)
    {
        ArgumentNullException.ThrowIfNull(row);
        _pipeline.ClearMessages(row.NodeId, includeDescendants);
        MessagesCleared?.Invoke(this, EventArgs.Empty);
    }

    /// <summary>Selects the parent row of the selected row.</summary>
    public void SelectParent()
    {
        if (SelectedRow is not { Depth: > 0 } row)
        {
            return;
        }

        for (int i = Rows.IndexOf(row) - 1; i >= 0; i--)
        {
            if (Rows[i].Depth < row.Depth)
            {
                SelectedRow = Rows[i];
                return;
            }
        }
    }

    /// <summary>Inserts sorted new children among the parent's existing (sorted) child rows.</summary>
    private void InsertChildren(TopicRow parent, List<TopicRow> children)
    {
        int parentIndex = Rows.IndexOf(parent);
        if (parentIndex < 0 || !parent.IsExpanded)
        {
            foreach (TopicRow child in children)
            {
                _visible.Remove(child.NodeId);
            }

            return;
        }

        int childDepth = parent.Depth + 1;
        List<(int Index, int Start, int Count)> plan = [];
        int next = 0;
        int i = parentIndex + 1;
        for (; i < Rows.Count && Rows[i].Depth >= childDepth && next < children.Count; i++)
        {
            TopicRow existing = Rows[i];
            if (existing.Depth != childDepth)
            {
                continue;
            }

            int start = next;
            while (next < children.Count && s_byName(children[next], existing) < 0)
            {
                next++;
            }

            if (next > start)
            {
                plan.Add((i, start, next - start));
            }
        }

        if (next < children.Count)
        {
            while (i < Rows.Count && Rows[i].Depth >= childDepth)
            {
                i++;
            }

            plan.Add((i, next, children.Count - next));
        }

        // Insert from the back so earlier indexes stay valid.
        for (int p = plan.Count - 1; p >= 0; p--)
        {
            Rows.InsertRange(plan[p].Index, children.GetRange(plan[p].Start, plan[p].Count));
        }
    }

    private List<TopicRow> CreateChildRows(TopicTree tree, TopicRow parent)
    {
        List<TopicRow> children = new List<TopicRow>(tree.GetChildCount(parent.NodeId));
        for (int id = tree.GetFirstChild(parent.NodeId); id != TopicTree.None; id = tree.GetNextSibling(id))
        {
            children.Add(CreateRow(tree, id, parent.Depth + 1));
        }

        return children;
    }

    /// <summary>Creates a row, registers it as visible and queues it for <see cref="Apply"/>.</summary>
    private TopicRow CreateRow(TopicTree tree, int id, int depth)
    {
        TopicRow row = new TopicRow(this, id, depth, tree.GetName(id).ToString(), tree.PreviewBytes);
        row.Capture(tree);
        _visible[id] = row;
        _dirty.Add(row);
        return row;
    }
}
