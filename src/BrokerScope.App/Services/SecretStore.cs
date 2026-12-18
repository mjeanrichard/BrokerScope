using System.ComponentModel;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Text;

namespace BrokerScope.App.Services;

/// <summary>OS secure storage for passwords.</summary>
public interface ISecretStore
{
    /// <summary>False where no secure storage is implemented; passwords are then not saved.</summary>
    bool IsAvailable { get; }

    string? Read(string key);

    void Write(string key, string userName, string secret);

    void Delete(string key);
}

public static class SecretStore
{
    /// <summary>Windows Credential Manager; macOS Keychain and Linux Secret Service are not implemented yet.</summary>
    public static ISecretStore Create() => OperatingSystem.IsWindows() ? new WindowsCredentialStore() : new UnavailableSecretStore();

    private sealed class UnavailableSecretStore : ISecretStore
    {
        public bool IsAvailable => false;

        public string? Read(string key) => null;

        public void Write(string key, string userName, string secret) =>
            throw new PlatformNotSupportedException("Saving passwords is not supported on this platform yet.");

        public void Delete(string key)
        {
        }
    }
}

/// <summary>Generic credentials in the Windows Credential Manager (visible under "Windows Credentials").</summary>
[SupportedOSPlatform("windows")]
internal sealed class WindowsCredentialStore : ISecretStore
{
    public bool IsAvailable => true;

    public string? Read(string key)
    {
        if (!NativeMethods.CredRead(key, NativeMethods.CredTypeGeneric, 0, out IntPtr handle))
        {
            int error = Marshal.GetLastWin32Error();
            return error == NativeMethods.ErrorNotFound ? null : throw new Win32Exception(error);
        }

        try
        {
            NativeMethods.Credential credential = Marshal.PtrToStructure<NativeMethods.Credential>(handle);
            if (credential.CredentialBlob == IntPtr.Zero || credential.CredentialBlobSize == 0)
            {
                return "";
            }

            byte[] blob = new byte[credential.CredentialBlobSize];
            Marshal.Copy(credential.CredentialBlob, blob, 0, blob.Length);
            return Encoding.Unicode.GetString(blob);
        }
        finally
        {
            NativeMethods.CredFree(handle);
        }
    }

    public void Write(string key, string userName, string secret)
    {
        byte[] blob = Encoding.Unicode.GetBytes(secret);
        IntPtr buffer = Marshal.AllocHGlobal(Math.Max(blob.Length, 1));
        try
        {
            Marshal.Copy(blob, 0, buffer, blob.Length);
            NativeMethods.Credential credential = new NativeMethods.Credential
            {
                Type = NativeMethods.CredTypeGeneric,
                TargetName = key,
                UserName = userName,
                CredentialBlob = buffer,
                CredentialBlobSize = (uint)blob.Length,
                Persist = NativeMethods.CredPersistLocalMachine,
            };
            if (!NativeMethods.CredWrite(ref credential, 0))
            {
                throw new Win32Exception(Marshal.GetLastWin32Error());
            }
        }
        finally
        {
            Array.Clear(blob);
            Marshal.FreeHGlobal(buffer);
        }
    }

    public void Delete(string key)
    {
        if (!NativeMethods.CredDelete(key, NativeMethods.CredTypeGeneric, 0))
        {
            int error = Marshal.GetLastWin32Error();
            if (error != NativeMethods.ErrorNotFound)
            {
                throw new Win32Exception(error);
            }
        }
    }

    private static class NativeMethods
    {
        public const uint CredTypeGeneric = 1;
        public const uint CredPersistLocalMachine = 2;
        public const int ErrorNotFound = 1168;

        [DllImport("advapi32.dll", EntryPoint = "CredReadW", CharSet = CharSet.Unicode, SetLastError = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
        [return: MarshalAs(UnmanagedType.Bool)]
        public static extern bool CredRead(string target, uint type, uint flags, out IntPtr credential);

        [DllImport("advapi32.dll", EntryPoint = "CredWriteW", CharSet = CharSet.Unicode, SetLastError = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
        [return: MarshalAs(UnmanagedType.Bool)]
        public static extern bool CredWrite(ref Credential credential, uint flags);

        [DllImport("advapi32.dll", EntryPoint = "CredDeleteW", CharSet = CharSet.Unicode, SetLastError = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
        [return: MarshalAs(UnmanagedType.Bool)]
        public static extern bool CredDelete(string target, uint type, uint flags);

        [DllImport("advapi32.dll", SetLastError = false)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
        public static extern void CredFree(IntPtr buffer);

        [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Unicode)]
        public struct Credential
        {
            public uint Flags;
            public uint Type;
            public string TargetName;
            public string? Comment;
            public long LastWritten;
            public uint CredentialBlobSize;
            public IntPtr CredentialBlob;
            public uint Persist;
            public uint AttributeCount;
            public IntPtr Attributes;
            public string? TargetAlias;
            public string UserName;
        }
    }
}
