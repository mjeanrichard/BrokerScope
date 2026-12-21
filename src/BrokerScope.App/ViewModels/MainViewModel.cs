using BrokerScope.App.Services;
using Avalonia.Threading;
using CommunityToolkit.Mvvm.ComponentModel;

namespace BrokerScope.App.ViewModels;

/// <summary>Composes the panels and refreshes them from the pipeline a few times per second.</summary>
public sealed partial class MainViewModel : ObservableObject, IDisposable
{
    private static readonly TimeSpan s_refreshInterval = TimeSpan.FromMilliseconds(250);

    private readonly Session _session = new();
    private readonly AppSettings _settings = AppSettings.Load();
    private readonly DispatcherTimer _timer;
    private bool _disposed;

    /// <summary>0 = Monitor, 1 = Connection, 2 = Subscriptions, 3 = Recording, 4 = Publish.</summary>
    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsMonitorPage), nameof(IsConnectionPage), nameof(IsSubscriptionsPage), nameof(IsRecordingPage), nameof(IsPublishPage))]
    private int _pageIndex = 1;

    public MainViewModel()
    {
        Subscriptions = new SubscriptionsViewModel(_session, _settings);
        Connection = new ConnectionViewModel(_session, _settings, () => [.. Subscriptions.EnabledFilters]);
        Recording = new RecordingViewModel(_session, _settings);
        Publish = new PublishViewModel(_session, Connection);
        Tree = new TopicTreeViewModel(_session.Pipeline);
        Details = new DetailsViewModel(_session.Pipeline);
        Status = new StatusViewModel(_session);
        Tree.PropertyChanged += (_, e) =>
        {
            if (e.PropertyName == nameof(TopicTreeViewModel.SelectedRow))
            {
                Details.Select(Tree.SelectedRow?.NodeId ?? Core.Tree.TopicTree.None);
            }
        };

        Tree.MessagesCleared += (_, _) =>
        {
            Details.Reload();
            Refresh();
        };

        Connection.Connected += (_, _) => PageIndex = 0;
        _timer = new DispatcherTimer(s_refreshInterval, DispatcherPriority.Background, (_, _) => Refresh());
        _timer.Start();
    }

    public bool IsMonitorPage => PageIndex == 0;

    public bool IsConnectionPage => PageIndex == 1;

    public bool IsSubscriptionsPage => PageIndex == 2;

    public bool IsRecordingPage => PageIndex == 3;

    public bool IsPublishPage => PageIndex == 4;

    public ConnectionViewModel Connection { get; }

    public SubscriptionsViewModel Subscriptions { get; }

    public RecordingViewModel Recording { get; }

    public PublishViewModel Publish { get; }

    public TopicTreeViewModel Tree { get; }

    public DetailsViewModel Details { get; }

    public StatusViewModel Status { get; }

    public void SaveSettings()
    {
        Connection.SaveTo(_settings);
        Subscriptions.SaveTo(_settings);
        Recording.SaveTo(_settings);
        _settings.Save();
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _timer.Stop();
        SaveSettings();
        _session.Dispose(); // completes an active recording
    }

    private void Refresh()
    {
        lock (_session.Pipeline.SyncRoot)
        {
            Tree.Capture();
            Details.Capture();
            Status.Capture();
        }

        Tree.Apply();
        Details.Apply();
        Status.Apply();
        Recording.Poll();
    }
}
