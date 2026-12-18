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
    private readonly Lock _producersLock = new();
    private IngestProducer[] _producerList = [];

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

    /// <summary>All producers so far (snapshot; safe to read from any thread).</summary>
    public IReadOnlyList<IngestProducer> Producers => Volatile.Read(ref _producerList);

    public async Task ConnectAsync(string name, BrokerConnectionOptions options, IReadOnlyCollection<string> filters, Action<string?> onDisconnected)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(options);
        await DisconnectAsync();

        // Allocating the ingest buffers (64 MB) and starting MQTTnet take long enough
        // to freeze the UI, so everything up to the connected client runs off the UI thread.
        (BrokerConnection connection, IngestProducer producer) = await Task.Run(() => OpenAsync(name, options, filters));
        connection.Disconnected += onDisconnected;
        Connection = connection;
        CurrentProducer = producer;
    }

    private async Task<(BrokerConnection Connection, IngestProducer Producer)> OpenAsync(
        string name, BrokerConnectionOptions options, IReadOnlyCollection<string> filters)
    {
        IngestProducer producer = GetOrAddProducer(name);
        producer.Subscriptions = SubscriptionSet.Empty;
        BrokerConnection connection = new BrokerConnection(producer, options);
        try
        {
            await connection.ConnectAsync().ConfigureAwait(false);
            await connection.SubscribeAsync(filters).ConfigureAwait(false);
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        return (connection, producer);
    }

    private IngestProducer GetOrAddProducer(string name)
    {
        lock (_producersLock)
        {
            if (!_producers.TryGetValue(name, out IngestProducer? producer))
            {
                producer = Pipeline.AddConnection(name);
                _producers.Add(name, producer);
                Volatile.Write(ref _producerList, [.. _producerList, producer]);
            }

            return producer;
        }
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
