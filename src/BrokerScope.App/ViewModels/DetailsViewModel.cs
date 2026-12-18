using System.Collections.ObjectModel;
using BrokerScope.App.Formatting;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Messages;
using BrokerScope.Core.Tree;
using BrokerScope.Core.Window;
using CommunityToolkit.Mvvm.ComponentModel;

namespace BrokerScope.App.ViewModels;

/// <summary>
/// Details of the selected topic: its messages still in the window (newest
/// first) and the selected (default: newest) message's payload.
/// </summary>
public sealed partial class DetailsViewModel : ObservableObject
{
    private readonly IngestPipeline _pipeline;
    private readonly List<MessageItem> _added = [];
    private int _nodeId = TopicTree.None;
    private long _capturedCount = -1;
    private long _lastSequence = -1;
    private long _oldestSequence = long.MaxValue;
    private bool _reset;
    private string? _pendingTopic;
    private MessageItem? _shown;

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

    public DetailsViewModel(IngestPipeline pipeline)
    {
        _pipeline = pipeline;
    }

    public bool HasMessage => ShownMessage is not null;

    public bool HasSelection => IsTopicSelected;

    /// <summary>Messages of the selected topic, newest first.</summary>
    public ObservableCollection<MessageItem> Messages { get; } = [];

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
        }

        long count = tree.GetOwnCount(_nodeId);
        if (count == _capturedCount)
        {
            return;
        }

        _capturedCount = count;
        _oldestSequence = long.MaxValue;
        foreach (MessageView message in _pipeline.Window.GetTopicMessages(_nodeId))
        {
            _oldestSequence = Math.Min(_oldestSequence, message.Sequence);
            if (message.Sequence > _lastSequence)
            {
                _added.Add(new MessageItem(message.Sequence, message.TimestampTicks, message.Qos, message.Retain, message.Payload.ToArray()));
                _lastSequence = message.Sequence;
            }
        }
    }

    /// <summary>Updates the message list and payload (UI thread, outside the lock).</summary>
    internal void Apply()
    {
        if (_reset)
        {
            _reset = false;
            Messages.Clear();
            SelectedMessage = null;
            _shown = null;
            Topic = _pendingTopic ?? "";
            IsTopicSelected = _nodeId != TopicTree.None;
        }

        // Drop messages evicted from the window, then add new ones on top.
        while (Messages.Count > 0 && Messages[^1].Sequence < _oldestSequence)
        {
            Messages.RemoveAt(Messages.Count - 1);
        }

        foreach (MessageItem item in _added)
        {
            Messages.Insert(0, item);
        }

        _added.Clear();
        ShowMessage(SelectedMessage ?? (Messages.Count > 0 ? Messages[0] : null));
    }

    partial void OnSelectedMessageChanged(MessageItem? value) => ShowMessage(value ?? (Messages.Count > 0 ? Messages[0] : null));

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
