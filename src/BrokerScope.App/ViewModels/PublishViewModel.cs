using System.Globalization;
using System.Text;
using BrokerScope.App.Services;
using BrokerScope.Mqtt;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;

namespace BrokerScope.App.ViewModels;

/// <summary>Publishes one message on the current connection; independent of ingest and recording.</summary>
public sealed partial class PublishViewModel : ObservableObject
{
    private readonly Session _session;
    private readonly ConnectionViewModel _connection;

    [ObservableProperty]
    [NotifyCanExecuteChangedFor(nameof(PublishCommand))]
    private string _topic = "";

    [ObservableProperty]
    private string _payload = "";

    [ObservableProperty]
    private bool _isHex;

    /// <summary>Index into QoS 0, 1, 2.</summary>
    [ObservableProperty]
    private int _qos;

    [ObservableProperty]
    private bool _retain;

    [ObservableProperty]
    private string _contentType = "";

    [ObservableProperty]
    private string _responseTopic = "";

    [ObservableProperty]
    private string _correlationData = "";

    [ObservableProperty]
    private string _expiry = "";

    /// <summary>One <c>name=value</c> per line.</summary>
    [ObservableProperty]
    private string _userProperties = "";

    [ObservableProperty]
    [NotifyCanExecuteChangedFor(nameof(PublishCommand))]
    private bool _isPublishing;

    [ObservableProperty]
    private string _error = "";

    [ObservableProperty]
    private string _status = "";

    public PublishViewModel(Session session, ConnectionViewModel connection)
    {
        _session = session;
        _connection = connection;
        connection.PropertyChanged += (_, e) =>
        {
            if (e.PropertyName == nameof(ConnectionViewModel.State))
            {
                OnPropertyChanged(nameof(IsConnected));
                PublishCommand.NotifyCanExecuteChanged();
            }
        };
    }

    public bool IsConnected => _connection.IsConnected;

    private bool CanPublish() => IsConnected && !IsPublishing && !string.IsNullOrWhiteSpace(Topic);

    [RelayCommand(CanExecute = nameof(CanPublish))]
    private async Task PublishAsync()
    {
        Error = "";
        Status = "";
        if (!TryBuild(out PublishRequest? request, out string error))
        {
            Error = error;
            return;
        }

        if (_session.Connection is not { IsConnected: true } connection)
        {
            Error = "Not connected.";
            return;
        }

        IsPublishing = true;
        try
        {
            await connection.PublishAsync(request);
            Status = string.Create(CultureInfo.InvariantCulture, $"Published {request.Payload.Length} bytes at {DateTime.Now:HH:mm:ss}");
        }
        catch (Exception ex)
        {
            Error = ex.Message;
        }
        finally
        {
            IsPublishing = false;
        }
    }

    private bool TryBuild(out PublishRequest request, out string error)
    {
        request = null!;
        string topic = Topic.Trim();
        if (topic.Length == 0 || topic.AsSpan().IndexOfAny('+', '#', '\0') >= 0)
        {
            error = "Topic must not be empty or contain wildcards (+, #).";
            return false;
        }

        byte[] payload;
        if (IsHex)
        {
            try
            {
                payload = Convert.FromHexString(string.Concat(Payload.Where(c => !char.IsWhiteSpace(c))));
            }
            catch (FormatException)
            {
                error = "Payload is not valid hex.";
                return false;
            }
        }
        else
        {
            payload = Encoding.UTF8.GetBytes(Payload);
        }

        uint expiry = 0;
        if (Expiry.Trim().Length > 0 && !uint.TryParse(Expiry.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out expiry))
        {
            error = "Expiry must be a number of seconds.";
            return false;
        }

        List<KeyValuePair<string, string>> properties = [];
        foreach (string line in UserProperties.Split('\n', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries))
        {
            int eq = line.IndexOf('=', StringComparison.Ordinal);
            if (eq <= 0)
            {
                error = $"User property \"{line}\" must be name=value.";
                return false;
            }

            properties.Add(new(line[..eq].Trim(), line[(eq + 1)..].Trim()));
        }

        request = new PublishRequest
        {
            Topic = topic,
            Payload = payload,
            Qos = (byte)Math.Clamp(Qos, 0, 2),
            Retain = Retain,
            ContentType = ContentType.Trim(),
            ResponseTopic = ResponseTopic.Trim(),
            CorrelationData = CorrelationData.Length == 0 ? null : Encoding.UTF8.GetBytes(CorrelationData),
            MessageExpiryInterval = expiry,
            PayloadIsUtf8 = !IsHex,
            UserProperties = properties,
        };
        error = "";
        return true;
    }
}
