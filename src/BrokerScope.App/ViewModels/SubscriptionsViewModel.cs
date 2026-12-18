using System.Collections.ObjectModel;
using BrokerScope.App.Services;
using BrokerScope.Core.Topics;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;

namespace BrokerScope.App.ViewModels;

/// <summary>Topic filters; enabled ones are subscribed, changes apply immediately while connected.</summary>
public sealed partial class SubscriptionsViewModel : ObservableObject
{
    private readonly Session _session;

    [ObservableProperty]
    [NotifyCanExecuteChangedFor(nameof(AddCommand))]
    private string _newFilter = "";

    [ObservableProperty]
    private string _error = "";

    public SubscriptionsViewModel(Session session, AppSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        _session = session;
        HashSet<string> disabled = new(settings.DisabledFilters, StringComparer.Ordinal);
        int enabledCount = 0;
        foreach (string filter in settings.Filters.Distinct(StringComparer.Ordinal).Where(f => TopicFilter.IsValid(f)))
        {
            bool enabled = !disabled.Contains(filter) && enabledCount < SubscriptionSet.MaxSubscriptions;
            enabledCount += enabled ? 1 : 0;
            Filters.Add(new SubscriptionItem(filter, enabled, OnEnabledChanged));
        }

        Filters.CollectionChanged += (_, _) => OnCountsChanged();
    }

    public ObservableCollection<SubscriptionItem> Filters { get; } = [];

    /// <summary>Filters to subscribe on connect.</summary>
    public IEnumerable<string> EnabledFilters => Filters.Where(f => f.IsEnabled).Select(f => f.Filter);

    public string CountText => $"{EnabledCount} of {SubscriptionSet.MaxSubscriptions} active";

    /// <summary>True when nothing is subscribed.</summary>
    public bool IsEmpty => EnabledCount == 0;

    public bool HasFilters => Filters.Count > 0;

    private int EnabledCount => Filters.Count(f => f.IsEnabled);

    public void SaveTo(AppSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Filters.Clear();
        settings.DisabledFilters.Clear();
        foreach (SubscriptionItem item in Filters)
        {
            settings.Filters.Add(item.Filter);
            if (!item.IsEnabled)
            {
                settings.DisabledFilters.Add(item.Filter);
            }
        }
    }

    private void OnCountsChanged()
    {
        OnPropertyChanged(nameof(CountText));
        OnPropertyChanged(nameof(IsEmpty));
        OnPropertyChanged(nameof(HasFilters));
    }

    private async void OnEnabledChanged(SubscriptionItem item, bool enabled)
    {
        Error = "";
        try
        {
            if (enabled && EnabledCount > SubscriptionSet.MaxSubscriptions)
            {
                item.SetEnabledSilently(false);
                Error = $"At most {SubscriptionSet.MaxSubscriptions} active subscriptions.";
                return;
            }

            OnCountsChanged();
            if (_session.Connection is { IsConnected: true } connection)
            {
                if (enabled)
                {
                    await connection.SubscribeAsync([item.Filter]);
                }
                else
                {
                    await connection.UnsubscribeAsync([item.Filter]);
                }
            }
        }
        catch (Exception ex)
        {
            item.SetEnabledSilently(!enabled);
            OnCountsChanged();
            Error = ex.Message;
        }
    }

    private bool CanAdd() => !string.IsNullOrWhiteSpace(NewFilter);

    [RelayCommand(CanExecute = nameof(CanAdd))]
    private async Task AddAsync()
    {
        string filter = NewFilter.Trim();
        Error = "";
        if (!TopicFilter.IsValid(filter))
        {
            Error = "Invalid topic filter.";
            return;
        }

        if (Filters.FirstOrDefault(f => f.Filter == filter) is { } existing)
        {
            NewFilter = "";
            existing.IsEnabled = true;
            return;
        }

        if (EnabledCount >= SubscriptionSet.MaxSubscriptions)
        {
            Error = $"At most {SubscriptionSet.MaxSubscriptions} active subscriptions.";
            return;
        }

        try
        {
            if (_session.Connection is { IsConnected: true } connection)
            {
                await connection.SubscribeAsync([filter]);
            }

            Filters.Add(new SubscriptionItem(filter, isEnabled: true, OnEnabledChanged));
            NewFilter = "";
        }
        catch (Exception ex)
        {
            Error = ex.Message;
        }
    }

    [RelayCommand]
    private async Task RemoveAsync(SubscriptionItem item)
    {
        Error = "";
        try
        {
            if (item.IsEnabled && _session.Connection is { IsConnected: true } connection)
            {
                await connection.UnsubscribeAsync([item.Filter]);
            }

            Filters.Remove(item);
        }
        catch (Exception ex)
        {
            Error = ex.Message;
        }
    }
}
