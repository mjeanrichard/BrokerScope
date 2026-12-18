using System.Collections.ObjectModel;
using BrokerScope.App.Services;
using BrokerScope.Core.Topics;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;

namespace BrokerScope.App.ViewModels;

/// <summary>Topic filters; applied immediately while connected.</summary>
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
        foreach (string filter in settings.Filters.Distinct(StringComparer.Ordinal).Where(f => TopicFilter.IsValid(f)).Take(SubscriptionSet.MaxSubscriptions))
        {
            Filters.Add(filter);
        }

        Filters.CollectionChanged += (_, _) =>
        {
            OnPropertyChanged(nameof(CountText));
            OnPropertyChanged(nameof(IsEmpty));
        };
    }

    public ObservableCollection<string> Filters { get; } = [];

    public string CountText => $"{Filters.Count} of {SubscriptionSet.MaxSubscriptions}";

    public bool IsEmpty => Filters.Count == 0;

    public void SaveTo(AppSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.Filters.Clear();
        foreach (string filter in Filters)
        {
            settings.Filters.Add(filter);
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

        if (Filters.Contains(filter))
        {
            NewFilter = "";
            return;
        }

        if (Filters.Count >= SubscriptionSet.MaxSubscriptions)
        {
            Error = $"At most {SubscriptionSet.MaxSubscriptions} subscriptions.";
            return;
        }

        try
        {
            if (_session.Connection is { IsConnected: true } connection)
            {
                await connection.SubscribeAsync([filter]);
            }

            Filters.Add(filter);
            NewFilter = "";
        }
        catch (Exception ex)
        {
            Error = ex.Message;
        }
    }

    [RelayCommand]
    private async Task RemoveAsync(string filter)
    {
        Error = "";
        try
        {
            if (_session.Connection is { IsConnected: true } connection)
            {
                await connection.UnsubscribeAsync([filter]);
            }

            Filters.Remove(filter);
        }
        catch (Exception ex)
        {
            Error = ex.Message;
        }
    }
}
