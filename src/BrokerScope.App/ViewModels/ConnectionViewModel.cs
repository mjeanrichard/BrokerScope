using System.Collections.ObjectModel;
using System.ComponentModel;
using System.Globalization;
using Avalonia.Threading;
using BrokerScope.App.Services;
using BrokerScope.Mqtt;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;

namespace BrokerScope.App.ViewModels;

public enum ConnectionState
{
    Disconnected,
    Connecting,
    Connected,
}

/// <summary>
/// Saved connections and the editor for the selected one. Connecting saves the
/// profile first. Passwords go to the OS secret store when "save password" is on.
/// </summary>
public sealed partial class ConnectionViewModel : ObservableObject
{
    private static readonly HashSet<string> s_editorFields =
    [
        nameof(Name), nameof(Host), nameof(Port), nameof(ClientId), nameof(Username), nameof(Password),
        nameof(SavePassword), nameof(UseTls), nameof(AllowUntrustedCertificates), nameof(IsV5),
    ];

    private readonly Session _session;
    private readonly ConnectionStore _store;
    private readonly ISecretStore _secrets;
    private readonly Func<IReadOnlyCollection<string>> _filters;
    private ProfileItem? _connectedItem;
    private bool _loading;

    [ObservableProperty]
    private ProfileItem? _selectedProfile;

    [ObservableProperty]
    private string _name = "";

    [ObservableProperty]
    private string _host = "";

    [ObservableProperty]
    private string _port = "";

    [ObservableProperty]
    private string _clientId = "";

    [ObservableProperty]
    private string _username = "";

    [ObservableProperty]
    private string _password = "";

    [ObservableProperty]
    private bool _savePassword;

    [ObservableProperty]
    private bool _useTls;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(ShowUntrustedWarning))]
    private bool _allowUntrustedCertificates;

    [ObservableProperty]
    private bool _isV5;

    [ObservableProperty]
    private bool _isDirty;

    [ObservableProperty]
    private bool _isConfirmingDelete;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsEditable), nameof(IsConnected), nameof(IsConnecting), nameof(StateText))]
    [NotifyCanExecuteChangedFor(nameof(ConnectCommand), nameof(DisconnectCommand), nameof(NewCommand), nameof(SaveCommand), nameof(DeleteCommand))]
    private ConnectionState _state;

    [ObservableProperty]
    private string _error = "";

    [ObservableProperty]
    private string _target = "";

    public ConnectionViewModel(Session session, AppSettings settings, Func<IReadOnlyCollection<string>> filters)
    {
        ArgumentNullException.ThrowIfNull(settings);
        _session = session;
        _filters = filters;
        _secrets = SecretStore.Create();
        _store = ConnectionStore.Load();
        foreach (ConnectionProfile profile in _store.Connections)
        {
            Profiles.Add(new ProfileItem(profile));
        }

        SelectedProfile = Profiles.FirstOrDefault(p => p.Profile.Id == settings.LastConnectionId) ?? Profiles.FirstOrDefault();
    }

    /// <summary>Raised on the UI thread after a successful connect.</summary>
    public event EventHandler? Connected;

    public ObservableCollection<ProfileItem> Profiles { get; } = [];

    public bool IsEditable => State == ConnectionState.Disconnected;

    public bool IsConnected => State == ConnectionState.Connected;

    public bool IsConnecting => State == ConnectionState.Connecting;

    public bool ShowUntrustedWarning => AllowUntrustedCertificates;

    public bool CanSavePassword => _secrets.IsAvailable;

    public string SavePasswordHint => _secrets.IsAvailable
        ? "Stored in Windows Credential Manager"
        : "Not supported on this platform yet";

    public string StateText => State switch
    {
        ConnectionState.Connecting => "Connecting…",
        ConnectionState.Connected => "Connected",
        _ => "Disconnected",
    };

    public void SaveTo(AppSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.LastConnectionId = (_connectedItem ?? SelectedProfile)?.Profile.Id;
    }

    protected override void OnPropertyChanged(PropertyChangedEventArgs e)
    {
        base.OnPropertyChanged(e);
        if (!_loading && e.PropertyName is not null && s_editorFields.Contains(e.PropertyName))
        {
            IsDirty = true;
            IsConfirmingDelete = false;
        }
    }

    partial void OnSelectedProfileChanged(ProfileItem? value)
    {
        Error = "";
        IsConfirmingDelete = false;
        LoadEditor(value?.Profile);
    }

    private void LoadEditor(ConnectionProfile? profile)
    {
        _loading = true;
        try
        {
            Name = profile?.Name ?? "";
            Host = profile?.Host ?? "";
            Port = profile?.Port.ToString(CultureInfo.InvariantCulture) ?? "";
            ClientId = profile?.ClientId ?? "";
            Username = profile?.Username ?? "";
            UseTls = profile?.UseTls ?? false;
            AllowUntrustedCertificates = profile?.AllowUntrustedCertificates ?? false;
            IsV5 = profile is null || profile.ProtocolVersion == MqttVersion.V500;
            SavePassword = profile is not null && profile.SavePassword && _secrets.IsAvailable;
            Password = SavePassword ? ReadPassword(profile!) : "";
            IsDirty = false;
        }
        finally
        {
            _loading = false;
        }
    }

    private string ReadPassword(ConnectionProfile profile)
    {
        try
        {
            return _secrets.Read(profile.SecretKey) ?? "";
        }
        catch (Win32Exception ex)
        {
            Error = $"Could not read the saved password: {ex.Message}";
            return "";
        }
    }

    [RelayCommand(CanExecute = nameof(IsEditable))]
    private void New()
    {
        string name = "New connection";
        for (int i = 2; Profiles.Any(p => string.Equals(p.Name, name, StringComparison.OrdinalIgnoreCase)); i++)
        {
            name = string.Create(CultureInfo.InvariantCulture, $"New connection {i}");
        }

        ProfileItem item = new ProfileItem(new ConnectionProfile { Name = name });
        Profiles.Add(item);
        SelectedProfile = item;
        IsDirty = true;
    }

    private bool CanSave() => IsEditable && SelectedProfile is not null;

    [RelayCommand(CanExecute = nameof(CanSave))]
    private void Save() => TrySave();

    /// <summary>Validates the editor and saves it into the selected profile, the file and the secret store.</summary>
    private bool TrySave()
    {
        Error = "";
        if (SelectedProfile is not { } item)
        {
            return false;
        }

        string name = Name.Trim();
        if (name.Length == 0)
        {
            Error = "Name is required.";
            return false;
        }

        if (Profiles.Any(p => p != item && string.Equals(p.Name, name, StringComparison.OrdinalIgnoreCase)))
        {
            Error = $"A connection named \"{name}\" already exists.";
            return false;
        }

        if (string.IsNullOrWhiteSpace(Host))
        {
            Error = "Host is required.";
            return false;
        }

        if (!int.TryParse(Port, NumberStyles.Integer, CultureInfo.InvariantCulture, out int port) || port is < 1 or > 65535)
        {
            Error = "Port must be 1–65535.";
            return false;
        }

        ConnectionProfile profile = item.Profile;
        profile.Name = name;
        profile.Host = Host.Trim();
        profile.Port = port;
        profile.ClientId = ClientId.Trim();
        profile.Username = Username;
        profile.UseTls = UseTls;
        profile.AllowUntrustedCertificates = AllowUntrustedCertificates;
        profile.ProtocolVersion = IsV5 ? MqttVersion.V500 : MqttVersion.V311;
        profile.SavePassword = SavePassword && _secrets.IsAvailable;
        item.Refresh();

        try
        {
            if (profile.SavePassword && Password.Length > 0)
            {
                _secrets.Write(profile.SecretKey, profile.Username, Password);
            }
            else
            {
                _secrets.Delete(profile.SecretKey);
            }

            SyncStore();
            _store.Save();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or Win32Exception)
        {
            Error = $"Could not save: {ex.Message}";
            return false;
        }

        _loading = true;
        Name = name;
        _loading = false;
        IsDirty = false;
        return true;
    }

    [RelayCommand(CanExecute = nameof(CanSave))]
    private void Delete()
    {
        if (SelectedProfile is not { } item)
        {
            return;
        }

        Error = "";
        if (!IsConfirmingDelete)
        {
            IsConfirmingDelete = true;
            return;
        }

        IsConfirmingDelete = false;
        int index = Profiles.IndexOf(item);
        Profiles.Remove(item);
        try
        {
            _secrets.Delete(item.Profile.SecretKey);
            SyncStore();
            _store.Save();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or Win32Exception)
        {
            Error = $"Could not delete: {ex.Message}";
        }

        SelectedProfile = Profiles.Count == 0 ? null : Profiles[Math.Min(index, Profiles.Count - 1)];
    }

    [RelayCommand]
    private void CancelDelete() => IsConfirmingDelete = false;

    private bool CanConnect() => State == ConnectionState.Disconnected && SelectedProfile is not null;

    [RelayCommand(CanExecute = nameof(CanConnect))]
    private async Task ConnectAsync()
    {
        if (SelectedProfile is not { } item || !TrySave())
        {
            return;
        }

        ConnectionProfile profile = item.Profile;
        BrokerConnectionOptions options = new BrokerConnectionOptions
        {
            Host = profile.Host,
            Port = profile.Port,
            ProtocolVersion = profile.ProtocolVersion,
            ClientId = string.IsNullOrWhiteSpace(profile.ClientId) ? null : profile.ClientId,
            Username = string.IsNullOrEmpty(profile.Username) ? null : profile.Username,
            Password = string.IsNullOrEmpty(Password) ? null : Password,
            UseTls = profile.UseTls,
            AllowUntrustedCertificates = profile.UseTls && profile.AllowUntrustedCertificates,
        };

        State = ConnectionState.Connecting;
        try
        {
            await _session.ConnectAsync(profile.Name, options, _filters(), OnDisconnected);
            _connectedItem = item;
            item.IsConnected = true;
            Target = profile.Name;
            State = ConnectionState.Connected;
            Connected?.Invoke(this, EventArgs.Empty);
        }
        catch (Exception ex)
        {
            State = ConnectionState.Disconnected;
            Error = ex.Message;
        }
    }

    private bool CanDisconnect() => State == ConnectionState.Connected;

    [RelayCommand(CanExecute = nameof(CanDisconnect))]
    private async Task DisconnectAsync()
    {
        try
        {
            await _session.DisconnectAsync();
        }
        catch (Exception ex)
        {
            Error = ex.Message;
        }

        SetDisconnected();
    }

    private void SetDisconnected()
    {
        if (_connectedItem is not null)
        {
            _connectedItem.IsConnected = false;
            _connectedItem = null;
        }

        State = ConnectionState.Disconnected;
    }

    /// <summary>Writes the list order and contents back to the store.</summary>
    private void SyncStore()
    {
        _store.Connections.Clear();
        foreach (ProfileItem item in Profiles)
        {
            _store.Connections.Add(item.Profile);
        }
    }

    /// <summary>Called on an MQTT thread; reason is null for a disconnect we asked for.</summary>
    private void OnDisconnected(string? reason)
    {
        if (reason is null)
        {
            return;
        }

        Dispatcher.UIThread.Post(() =>
        {
            Error = $"Connection lost: {reason}";
            SetDisconnected();
        });
    }
}
