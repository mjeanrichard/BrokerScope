using System.Diagnostics;
using Avalonia;
using BrokerScope.App.Formatting;
using BrokerScope.Core.Tree;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;

namespace BrokerScope.App.ViewModels;

/// <summary>
/// One visible tree node. Values are captured from the tree under the pipeline
/// lock (<see cref="Capture"/>) and turned into display text afterwards (<see cref="Apply"/>).
/// </summary>
public sealed partial class TopicRow : ObservableObject
{
    private const double IndentWidth = 16;

    private readonly TopicTreeViewModel _owner;
    private readonly byte[] _previewBytes;
    private int _previewLength;
    private int _payloadLength;
    private long _ownCount;
    private long _subtreeCount;
    private long _lastTicks;
    private long _subtreeLastTicks;
    private int _childCount;
    private long _shownOwnCount;
    private long _shownSubtreeCount;
    private long _activeUntil;
    private bool _applied;

    [ObservableProperty]
    private string _countText = "";

    [ObservableProperty]
    private string _preview = "";

    [ObservableProperty]
    private string _lastText = "";

    [ObservableProperty]
    private bool _canExpand;

    [ObservableProperty]
    private bool _showExpanded;

    /// <summary>A message arrived recently (own, or descendants while collapsed).</summary>
    [ObservableProperty]
    private bool _isActive;

    public TopicRow(TopicTreeViewModel owner, int nodeId, int depth, string name, int previewBytes)
    {
        _owner = owner;
        NodeId = nodeId;
        Depth = depth;
        Name = name;
        Indent = new Thickness(depth * IndentWidth, 0, 0, 0);
        _previewBytes = new byte[previewBytes];
    }

    public int NodeId { get; }

    public int Depth { get; }

    public string Name { get; }

    /// <summary>Name shown in the tree; an empty level (leading, trailing or double slash) gets a placeholder.</summary>
    public string DisplayName => Name.Length == 0 ? "(empty)" : Name;

    public bool IsEmptyName => Name.Length == 0;

    public Thickness Indent { get; }

    public bool IsExpanded { get; internal set; }

    public bool HasChildren => _childCount > 0;

    /// <summary>Reads the node's values; call under the pipeline lock.</summary>
    internal void Capture(TopicTree tree)
    {
        _ownCount = tree.GetOwnCount(NodeId);
        _subtreeCount = tree.GetSubtreeCount(NodeId);
        _lastTicks = tree.GetLastTicks(NodeId);
        _subtreeLastTicks = tree.GetSubtreeLastTicks(NodeId);
        _childCount = tree.GetChildCount(NodeId);
        _payloadLength = tree.GetLastPayloadLength(NodeId);
        ReadOnlySpan<byte> preview = tree.GetPreview(NodeId);
        preview.CopyTo(_previewBytes);
        _previewLength = preview.Length;
    }

    /// <summary>Updates the display text from the captured values (UI thread, no lock).</summary>
    internal void Apply()
    {
        bool showSubtree = !IsExpanded && _childCount > 0;
        bool arrived = showSubtree ? _subtreeCount > _shownSubtreeCount : _ownCount > _shownOwnCount;
        _shownOwnCount = _ownCount;
        _shownSubtreeCount = _subtreeCount;
        if (arrived && _applied)
        {
            _activeUntil = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 3 / 10;
            IsActive = true;
            _owner.TrackActive(this);
        }

        _applied = true;
        string own = _ownCount > 0 ? Format.Count(_ownCount) : "";
        string subtree = showSubtree ? $"({Format.Count(_subtreeCount)})" : "";
        CountText = own.Length > 0 && subtree.Length > 0 ? $"{own} {subtree}" : own + subtree;
        Preview = _ownCount > 0 ? Format.Preview(_previewBytes.AsSpan(0, _previewLength), _payloadLength > _previewLength) : "";
        LastText = Format.Time(showSubtree ? _subtreeLastTicks : _lastTicks);
        CanExpand = _childCount > 0;
        ShowExpanded = IsExpanded;
    }

    /// <summary>Clears the activity flag once its time is up; returns true when cleared.</summary>
    internal bool ExpireActivity(long now)
    {
        if (now < _activeUntil)
        {
            return false;
        }

        IsActive = false;
        return true;
    }

    [RelayCommand]
    private void Toggle() => _owner.Toggle(this);

    [RelayCommand]
    private void ClearMessages() => _owner.ClearMessages(this, includeDescendants: false);

    [RelayCommand]
    private void ClearSubtreeMessages() => _owner.ClearMessages(this, includeDescendants: true);
}
