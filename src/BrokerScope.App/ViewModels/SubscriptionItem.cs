using CommunityToolkit.Mvvm.ComponentModel;

namespace BrokerScope.App.ViewModels;

/// <summary>A saved topic filter; only enabled ones are subscribed.</summary>
public sealed partial class SubscriptionItem : ObservableObject
{
    private readonly Action<SubscriptionItem, bool> _enabledChanged;
    private bool _silent;

    [ObservableProperty]
    private bool _isEnabled;

    public SubscriptionItem(string filter, bool isEnabled, Action<SubscriptionItem, bool> enabledChanged)
    {
        Filter = filter;
        _isEnabled = isEnabled;
        _enabledChanged = enabledChanged;
    }

    public string Filter { get; }

    /// <summary>Sets the state without notifying the owner (used to revert a failed toggle).</summary>
    public void SetEnabledSilently(bool value)
    {
        _silent = true;
        try
        {
            IsEnabled = value;
        }
        finally
        {
            _silent = false;
        }
    }

    partial void OnIsEnabledChanged(bool value)
    {
        if (!_silent)
        {
            _enabledChanged(this, value);
        }
    }
}
