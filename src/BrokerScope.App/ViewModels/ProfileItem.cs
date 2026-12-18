using System.Globalization;
using BrokerScope.App.Services;
using CommunityToolkit.Mvvm.ComponentModel;

namespace BrokerScope.App.ViewModels;

/// <summary>A saved connection in the list.</summary>
public sealed partial class ProfileItem : ObservableObject
{
    [ObservableProperty]
    private string _name = "";

    [ObservableProperty]
    private string _summary = "";

    [ObservableProperty]
    private bool _isConnected;

    public ProfileItem(ConnectionProfile profile)
    {
        Profile = profile;
        Refresh();
    }

    public ConnectionProfile Profile { get; }

    public void Refresh()
    {
        Name = Profile.Name;
        Summary = string.Create(CultureInfo.InvariantCulture, $"{Profile.Host}:{Profile.Port}");
    }
}
