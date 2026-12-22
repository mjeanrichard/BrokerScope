using BrokerScope.App.Formatting;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Messages;
using BrokerScope.Core.Tree;
using BrokerScope.Core.Window;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;

namespace BrokerScope.App.ViewModels;

/// <summary>
/// Details of the selected topic: its messages still in the window (newest
/// first), optionally including descendants, and the selected (default:
/// newest) message's payload. While a message is selected the list is paused:
/// new messages are held back until the selection is cleared.
/// </summary>
public sealed partial class DetailsViewModel : ObservableObject
{
    /// <summary>Max messages listed when descendants are included.</summary>
    private const int SubtreeLimit = 1000;

    private readonly IngestPipeline _pipeline;
    private readonly List<MessageItem> _added = [];
    private readonly List<MessageItem> _pending = [];
    private int _nodeId = TopicTree.None;
    private long _capturedCount = -1;
    private long _lastSequence = -1;
    private long _oldestSequence = long.MaxValue;
    private bool _reset;
    private bool _subtree;
    private int _labelStart;
    private string? _pendingTopic;
    private MessageItem? _shown;
    private long _pendingCount;

    [ObservableProperty]
    private string _topic = "";

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(HasMessage))]
    private MessageItem? _shownMessage;

    [ObservableProperty]
    private string _kindText = "";

    [ObservableProperty]
    private string _sizeText = "";

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(HasSelection))]
    private bool _isTopicSelected;

    [ObservableProperty]
    private string _emptyText = "Select a topic";

    [ObservableProperty]
    private string _payloadText = "";

    [ObservableProperty]
    private MessageItem? _selectedMessage;

    /// <summary>True while no message is selected: the newest message is shown and the list updates live.</summary>
    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsPaused))]
    private bool _isFollowing = true;

    /// <summary>Messages received while paused (not yet in the list).</summary>
    [ObservableProperty]
    private string _pendingText = "";

    /// <summary>User properties table expanded; collapsed by default, kept while browsing messages.</summary>
    [ObservableProperty]
    private bool _showUserProperties;

    /// <summary>Also list messages of all descendant topics.</summary>
    [ObservableProperty]
    private bool _includeDescendants;

    public DetailsViewModel(IngestPipeline pipeline)
    {
        _pipeline = pipeline;
    }

    public bool HasMessage => ShownMessage is not null;

    public bool HasSelection => IsTopicSelected;

    public bool IsPaused => !IsFollowing;

    /// <summary>Messages of the selected topic, newest first.</summary>
    public RowList<MessageItem> Messages { get; } = [];

    /// <summary>Switches to another node; the next capture reloads everything.</summary>
    public void Select(int nodeId)
    {
        _nodeId = nodeId;
        _capturedCount = -1;
        _lastSequence = -1;
        _reset = true;
        _pendingTopic = null;
        Refresh();
    }

    /// <summary>Reloads the message list of the current node (after messages were removed).</summary>
    public void Reload()
    {
        if (_nodeId != TopicTree.None)
        {
            Select(_nodeId);
        }
    }

    /// <summary>Copies new messages of the selected topic; call under the pipeline lock.</summary>
    internal void Capture()
    {
        if (_nodeId == TopicTree.None)
        {
            return;
        }

        TopicTree tree = _pipeline.Tree;
        if (_reset)
        {
            _pendingTopic = tree.GetPath(_nodeId);
            _subtree = IncludeDescendants;

            // Labels are relative to the selected node's parent (full topic below a connection root).
            int parent = tree.GetParent(_nodeId);
            _labelStart = parent == TopicTree.None || tree.GetParent(parent) == TopicTree.None
                ? 0
                : tree.GetPathSpan(parent).Length + 1;
        }

        long count = _subtree ? tree.GetSubtreeCount(_nodeId) : tree.GetOwnCount(_nodeId);
        if (count == _capturedCount)
        {
            return;
        }

        _capturedCount = count;
        if (_subtree)
        {
            CaptureSubtree(tree);
            return;
        }

        _oldestSequence = long.MaxValue;
        foreach (MessageView message in _pipeline.Window.GetTopicMessages(_nodeId))
        {
            _oldestSequence = Math.Min(_oldestSequence, message.Sequence);
            if (message.Sequence > _lastSequence)
            {
                _added.Add(new MessageItem(message.Sequence, message.TimestampTicks, message.Qos, message.Retain, message.Payload.ToArray(), message.Properties));
                _lastSequence = message.Sequence;
            }
        }
    }

    /// <summary>
    /// Walks the window newest first and copies new messages of the subtree;
    /// stops at the last copied message or the list limit.
    /// </summary>
    private void CaptureSubtree(TopicTree tree)
    {
        long newest = _lastSequence;
        foreach (MessageView message in _pipeline.Window.GetAllMessagesNewestFirst())
        {
            if (message.Sequence <= _lastSequence || _added.Count >= SubtreeLimit)
            {
                break;
            }

            if (!IsInSubtree(tree, message.TopicId))
            {
                continue;
            }

            newest = Math.Max(newest, message.Sequence);
            string label = tree.GetPathSpan(message.TopicId)[_labelStart..].ToString();
            _added.Add(new MessageItem(message.Sequence, message.TimestampTicks, message.Qos, message.Retain, message.Payload.ToArray(), message.Properties, label));
        }

        _added.Reverse(); // Apply expects oldest first
        _lastSequence = newest;
        _oldestSequence = long.MinValue; // evicted messages are not tracked; the list is capped instead
    }

    private bool IsInSubtree(TopicTree tree, int id)
    {
        for (; id != TopicTree.None; id = tree.GetParent(id))
        {
            if (id == _nodeId)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Updates the message list and payload (UI thread, outside the lock).</summary>
    internal void Apply()
    {
        if (_reset)
        {
            _reset = false;
            Messages.Clear();
            _pending.Clear();
            _pendingCount = 0;
            PendingText = "";
            SelectedMessage = null;
            _shown = null;
            Topic = _pendingTopic ?? "";
            IsTopicSelected = _nodeId != TopicTree.None;
        }

        _pending.AddRange(_added);
        _pendingCount += _added.Count;
        _added.Clear();
        if (_pending.Count > SubtreeLimit)
        {
            _pending.RemoveRange(0, _pending.Count - SubtreeLimit);
        }

        if (!IsFollowing)
        {
            // Paused: keep the list still so it can be browsed; only report what is waiting.
            PendingText = _pendingCount == 0 ? "" : $"{_pendingCount:N0} new";
            return;
        }

        // Drop messages evicted from the window, then add new ones on top.
        int keep = Messages.Count;
        while (keep > 0 && Messages[keep - 1].Sequence < _oldestSequence)
        {
            keep--;
        }

        Messages.RemoveRange(keep, Messages.Count - keep);
        if (_pending.Count > 0)
        {
            _pending.Reverse(); // newest first
            Messages.InsertRange(0, _pending);
            _pending.Clear();
        }

        _pendingCount = 0;
        PendingText = "";
        if (Messages.Count > SubtreeLimit)
        {
            Messages.RemoveRange(SubtreeLimit, Messages.Count - SubtreeLimit);
        }

        ShowMessage(Messages.Count > 0 ? Messages[0] : null);
    }

    /// <summary>Clears the selection: shows the newest message and resumes live updates.</summary>
    [RelayCommand]
    private void FollowNewest()
    {
        SelectedMessage = null;
        Apply();
    }

    [RelayCommand]
    private void ToggleUserProperties() => ShowUserProperties = !ShowUserProperties;

    partial void OnIncludeDescendantsChanged(bool value)
    {
        if (_nodeId != TopicTree.None)
        {
            Select(_nodeId);
        }
    }

    partial void OnSelectedMessageChanged(MessageItem? value)
    {
        // Selecting pauses; clearing the selection (also Ctrl+click) resumes at the next refresh.
        IsFollowing = value is null;
        ShowMessage(value ?? (Messages.Count > 0 ? Messages[0] : null));
    }

    private void Refresh()
    {
        lock (_pipeline.SyncRoot)
        {
            Capture();
        }

        Apply();
    }

    private void ShowMessage(MessageItem? message)
    {
        if (ReferenceEquals(message, _shown))
        {
            return;
        }

        _shown = message;
        ShownMessage = message;
        if (message is null)
        {
            PayloadText = "";
            KindText = "";
            SizeText = "";
            return;
        }

        (PayloadKind kind, string text) = PayloadFormatter.Format(message.Payload);
        KindText = kind switch
        {
            PayloadKind.Json => "JSON",
            PayloadKind.Binary => "Binary",
            _ => "Text",
        };
        SizeText = Format.Bytes(message.Payload.Length);
        PayloadText = text;
    }
}
