using System.Text.Json.Serialization;
using BrokerScope.Mqtt;

namespace BrokerScope.App.Services;

/// <summary>A saved broker connection. The password is kept in the OS secret store, never here.</summary>
public sealed class ConnectionProfile
{
    public Guid Id { get; init; } = Guid.NewGuid();

    public string Name { get; set; } = "";

    public string Host { get; set; } = "localhost";

    public int Port { get; set; } = 1883;

    public MqttVersion ProtocolVersion { get; set; } = MqttVersion.V500;

    public string ClientId { get; set; } = "";

    public string Username { get; set; } = "";

    public bool UseTls { get; set; }

    public bool AllowUntrustedCertificates { get; set; }

    /// <summary>The password is stored in the OS secret store under <see cref="SecretKey"/>.</summary>
    public bool SavePassword { get; set; }

    [JsonIgnore]
    public string SecretKey => $"BrokerScope/connection/{Id:D}";
}

/// <summary>Saved connections (<c>connections.json</c>).</summary>
public sealed class ConnectionStore
{
    public const string FileName = "connections.json";

    public IList<ConnectionProfile> Connections { get; init; } = [];

    /// <summary>Loads the saved connections; a "Local broker" profile if there are none.</summary>
    public static ConnectionStore Load()
    {
        ConnectionStore store = JsonFile.Load<ConnectionStore>(FileName) ?? new ConnectionStore();
        if (store.Connections.Count == 0)
        {
            store.Connections.Add(new ConnectionProfile { Name = "Local broker" });
        }

        return store;
    }

    /// <exception cref="IOException">The file could not be written.</exception>
    public void Save() => JsonFile.Save(FileName, this);
}
