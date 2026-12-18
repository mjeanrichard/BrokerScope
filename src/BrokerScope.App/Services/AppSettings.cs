namespace BrokerScope.App.Services;

public enum RecordingLayout
{
    SingleFile,
    PerSubscription,
}

/// <summary>UI settings (<c>settings.json</c>): last used connection, subscriptions, recording options.</summary>
public sealed class AppSettings
{
    public const string FileName = "settings.json";

    public Guid? LastConnectionId { get; set; }

    /// <summary>All saved topic filters, in display order.</summary>
    public IList<string> Filters { get; init; } = ["#"];

    /// <summary>Saved filters that are not subscribed.</summary>
    public IList<string> DisabledFilters { get; init; } = [];

    public RecordingLayout RecordingLayout { get; set; } = RecordingLayout.SingleFile;

    public string RecordingPath { get; set; } = "";

    public static AppSettings Load() => JsonFile.Load<AppSettings>(FileName) ?? new AppSettings();

    public void Save()
    {
        try
        {
            JsonFile.Save(FileName, this);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Settings are a convenience; ignore write failures.
        }
    }
}
