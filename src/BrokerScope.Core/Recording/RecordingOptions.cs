namespace BrokerScope.Core.Recording;

public sealed class RecordingOptions
{
    /// <summary>Start a new file when the current one would exceed this size (0 = never).</summary>
    public long MaxFileBytes { get; init; } = 1024L * 1024 * 1024;

    /// <summary>Start a new file after this many messages (0 = never).</summary>
    public long MaxFileMessages { get; init; }

    /// <summary>Stop recording when free disk space drops below this.</summary>
    public long MinFreeDiskBytes { get; init; } = 1024L * 1024 * 1024;

    /// <summary>Check free disk space every time this many bytes were written.</summary>
    public long DiskCheckIntervalBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>Write buffer per open file.</summary>
    public int WriteBufferBytes { get; init; } = 1024 * 1024;

    /// <summary>Returns free bytes on the volume containing the given path.</summary>
    public Func<string, long> FreeSpaceProbe { get; init; } = GetFreeSpace;

    internal bool RollsOver => MaxFileBytes > 0 || MaxFileMessages > 0;

    internal static long GetFreeSpace(string path) =>
        new DriveInfo(Path.GetPathRoot(Path.GetFullPath(path))!).AvailableFreeSpace;
}

public enum RecordingStatus
{
    Recording,
    Completed,
    StoppedLowDiskSpace,
    Faulted,
}
