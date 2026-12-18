using System.Text.Json;
using System.Text.Json.Serialization;

namespace BrokerScope.App.Services;

/// <summary>Reads and writes the app's JSON files in the per-user app data folder.</summary>
public static class JsonFile
{
    private static readonly JsonSerializerOptions s_options = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
        Converters = { new JsonStringEnumConverter() },
    };

    /// <summary><c>%APPDATA%/BrokerScope</c>, <c>~/Library/Application Support/BrokerScope</c> or <c>~/.config/BrokerScope</c>.</summary>
    public static string Folder { get; } = Path.Combine(
        Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "BrokerScope");

    /// <summary>Loads a file; <c>null</c> if it is missing or unreadable.</summary>
    public static T? Load<T>(string fileName)
        where T : class
    {
        string path = Path.Combine(Folder, fileName);
        try
        {
            return File.Exists(path) ? JsonSerializer.Deserialize<T>(File.ReadAllText(path), s_options) : null;
        }
        catch (Exception ex) when (ex is IOException or JsonException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>Writes a file atomically (temp file + rename).</summary>
    public static void Save<T>(string fileName, T value)
    {
        Directory.CreateDirectory(Folder);
        string path = Path.Combine(Folder, fileName);
        string temp = path + ".tmp";
        File.WriteAllText(temp, JsonSerializer.Serialize(value, s_options));
        File.Move(temp, path, overwrite: true);
    }
}
