using BrokerScope.Core.Ingest;
using BrokerScope.Core.Topics;
using BrokerScope.Mqtt;

namespace BrokerScope.App.Services;

/// <summary>
/// Owns the ingest pipeline and the (single) broker connection. Each connection
/// name gets its own pipeline connection (tree root, recording name), reused when
/// connecting with the same name again.
/// </summary>
public sealed class Session : IDisposable
{
    private readonly Dictionary<string, IngestProducer> _producers = new(StringComparer.Ordinal);

    public Session()
    {
        Pipeline = new IngestPipeline();
        Pipeline.Start();
    }

    public IngestPipeline Pipeline { get; }

    /// <summary>The current connection; may already be disconnected by the broker.</summary>
    public BrokerConnection? Connection { get; private set; }

    /// <summary>Producer of the current or last connection.</summary>
    public IngestProducer? CurrentProducer { get; private set; }

    public IReadOnlyCollection<IngestProducer> Producers => _producers.Values;

    public async Task ConnectAsync(string name, BrokerConnectionOptions options, IReadOnlyCollection<string> filters, Action<string?> onDisconnected)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(options);
        await DisconnectAsync();
        if (!_producers.TryGetValue(name, out IngestProducer? producer))
        {
            producer = Pipeline.AddConnection(name);
            _producers.Add(name, producer);
        }

        producer.Subscriptions = SubscriptionSet.Empty;
        BrokerConnection connection = new BrokerConnection(producer, options);
        try
        {
            await connection.ConnectAsync();
            await connection.SubscribeAsync(filters);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }

        connection.Disconnected += onDisconnected;
        Connection = connection;
        CurrentProducer = producer;
    }

    public async Task DisconnectAsync()
    {
        if (Connection is { } connection)
        {
            Connection = null;
            await connection.DisposeAsync();
        }
    }

    public void Dispose()
    {
        // Disconnecting can block briefly; do it off the UI thread's context.
        Task.Run(DisconnectAsync).Wait(TimeSpan.FromSeconds(5));
        Pipeline.Dispose();
    }
}
