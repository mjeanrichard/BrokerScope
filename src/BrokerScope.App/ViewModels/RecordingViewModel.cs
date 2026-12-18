using System.Globalization;
using BrokerScope.App.Formatting;
using BrokerScope.App.Services;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Recording;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;

namespace BrokerScope.App.ViewModels;

/// <summary>
/// Starts / stops a recording of the current connection. Single file: the
/// chosen <c>.jsonl</c> (must not exist), or a new file in the default folder.
/// Per subscription: a new <c>{start}_{connection}</c> folder inside the
/// chosen (or default) folder.
/// </summary>
public sealed partial class RecordingViewModel : ObservableObject
{
    private readonly Session _session;
    private RecordingSink? _sink;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsPerSubscription), nameof(PathHint))]
    private bool _isSingleFile;

    [ObservableProperty]
    private string _path;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsEditable))]
    [NotifyCanExecuteChangedFor(nameof(StartCommand), nameof(StopCommand))]
    private bool _isRecording;

    [ObservableProperty]
    private string _statusText = "";

    [ObservableProperty]
    private string _error = "";

    /// <summary>File or folder of the current / last recording.</summary>
    [ObservableProperty]
    private string _target = "";

    public RecordingViewModel(Session session, AppSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        _session = session;
        _isSingleFile = settings.RecordingLayout == RecordingLayout.SingleFile;
        _path = settings.RecordingPath;
    }

    public static string DefaultFolder { get; } = System.IO.Path.Combine(
        Environment.GetFolderPath(Environment.SpecialFolder.MyDocuments), "BrokerScope", "recordings");

    public bool IsPerSubscription
    {
        get => !IsSingleFile;
        set => IsSingleFile = !value;
    }

    public bool IsEditable => !IsRecording;

    public string PathHint => IsSingleFile ? $"File (empty: new file in {DefaultFolder})" : $"Folder (empty: {DefaultFolder})";

    /// <summary>Set by the view: shows a file or folder picker and returns the chosen path.</summary>
    public Func<bool, Task<string?>>? PickPath { get; set; }

    public void SaveTo(AppSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.RecordingLayout = IsSingleFile ? RecordingLayout.SingleFile : RecordingLayout.PerSubscription;
        settings.RecordingPath = Path;
    }

    /// <summary>Refreshes counters; stops the recording if it ended by itself (low disk space, error).</summary>
    internal void Poll()
    {
        if (_sink is null)
        {
            return;
        }

        StatusText = $"{Format.Count(_sink.MessagesWritten)} messages, {Format.Bytes(_sink.BytesWritten)}";
        if (_sink.Status != RecordingStatus.Recording)
        {
            Error = _sink.Status == RecordingStatus.StoppedLowDiskSpace
                ? "Recording stopped: low disk space."
                : $"Recording stopped: {_sink.Error?.Message}";
            _ = StopAsync();
        }
    }

    [RelayCommand]
    private async Task BrowseAsync()
    {
        if (PickPath is not null && await PickPath(IsSingleFile) is { } path)
        {
            Path = path;
        }
    }

    private bool CanStart() => !IsRecording;

    [RelayCommand(CanExecute = nameof(CanStart))]
    private void Start()
    {
        Error = "";
        IngestProducer? producer = _session.CurrentProducer;
        if (producer is null || _session.Connection is not { IsConnected: true })
        {
            Error = "Connect first.";
            return;
        }

        string stamp = DateTime.Now.ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture);
        string name = $"{stamp}_{FolderName.Encode(producer.Name)}";
        try
        {
            RecordingSink sink;
            string target;
            if (IsSingleFile)
            {
                target = string.IsNullOrWhiteSpace(Path) ? System.IO.Path.Combine(DefaultFolder, name + ".jsonl") : Path.Trim();
                Directory.CreateDirectory(System.IO.Path.GetDirectoryName(System.IO.Path.GetFullPath(target))!);
                sink = new SingleFileRecordingSink(target, connectionIndex: producer.ConnectionIndex);
            }
            else
            {
                string parent = string.IsNullOrWhiteSpace(Path) ? DefaultFolder : Path.Trim();
                target = System.IO.Path.Combine(parent, name);
                sink = new PerSubscriptionRecordingSink(target, connectionIndex: producer.ConnectionIndex);
            }

            _session.Pipeline.AddSink(sink);
            _sink = sink;
            IsRecording = true;
            Target = target;
            StatusText = "Recording…";
        }
        catch (Exception ex)
        {
            Error = ex.Message;
        }
    }

    private bool CanStop() => IsRecording;

    [RelayCommand(CanExecute = nameof(CanStop))]
    private async Task StopAsync()
    {
        if (_sink is not { } sink)
        {
            return;
        }

        _sink = null;
        try
        {
            await _session.Pipeline.RemoveSinkAsync(sink);
        }
        catch (Exception ex)
        {
            Error = ex.Message;
        }

        StatusText = $"Stopped: {Format.Count(sink.MessagesWritten)} messages, {Format.Bytes(sink.BytesWritten)}";
        IsRecording = false;
    }
}
