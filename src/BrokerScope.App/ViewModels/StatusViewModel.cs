using System.Diagnostics;
using BrokerScope.App.Formatting;
using BrokerScope.App.Services;
using BrokerScope.Core.Ingest;
using CommunityToolkit.Mvvm.ComponentModel;

namespace BrokerScope.App.ViewModels;

/// <summary>Totals shown in the status bar.</summary>
public sealed partial class StatusViewModel : ObservableObject
{
    private readonly Session _session;
    private readonly Stopwatch _clock = Stopwatch.StartNew();
    private int _topics;
    private long _windowBytes;
    private long _windowCap;
    private long _lastReceived;
    private TimeSpan _lastTime;
    private double _rate;

    [ObservableProperty]
    private string _text = "";

    [ObservableProperty]
    private string _error = "";

    public StatusViewModel(Session session)
    {
        _session = session;
    }

    /// <summary>Call under the pipeline lock.</summary>
    internal void Capture()
    {
        IngestPipeline pipeline = _session.Pipeline;
        _topics = pipeline.Tree.TopicCount;
        _windowBytes = pipeline.Window.UsedBytes;
        _windowCap = pipeline.Window.MemoryCapBytes;
    }

    internal void Apply()
    {
        long received = 0;
        long dropped = 0;
        foreach (IngestProducer producer in _session.Producers)
        {
            received += producer.ReceivedCount;
            dropped += producer.DroppedCount;
        }

        TimeSpan now = _clock.Elapsed;
        double seconds = (now - _lastTime).TotalSeconds;
        if (seconds >= 1)
        {
            _rate = (received - _lastReceived) / seconds;
            _lastReceived = received;
            _lastTime = now;
        }

        Text = $"Received {Format.Count(received)}   {Format.Count((long)_rate)} msg/s   Dropped {Format.Count(dropped)}   " +
            $"Topics {Format.Count(_topics)}   Window {Format.Bytes(_windowBytes)} / {Format.Bytes(_windowCap)}";
        Error = _session.Pipeline.Error is { } error ? $"Pipeline stopped: {error.Message}" : "";
    }
}
