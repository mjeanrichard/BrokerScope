using System.Buffers;

namespace BrokerScope.Core.Memory;

/// <summary>
/// <see cref="IBufferWriter{T}"/> over a single growable array that is kept
/// between uses. After warm-up, <see cref="Clear"/> + writes allocate nothing.
/// </summary>
internal sealed class ReusableBufferWriter(int initialCapacity = 256) : IBufferWriter<byte>
{
    private byte[] _buffer = new byte[Math.Max(initialCapacity, 16)];

    public int WrittenCount { get; private set; }

    public ReadOnlySpan<byte> WrittenSpan => _buffer.AsSpan(0, WrittenCount);

    public ReadOnlyMemory<byte> WrittenMemory => _buffer.AsMemory(0, WrittenCount);

    public int Capacity => _buffer.Length;

    public void Clear() => WrittenCount = 0;

    public void Advance(int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(count, _buffer.Length - WrittenCount);
        WrittenCount += count;
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureFree(sizeHint);
        return _buffer.AsMemory(WrittenCount);
    }

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        EnsureFree(sizeHint);
        return _buffer.AsSpan(WrittenCount);
    }

    public void Write(ReadOnlySpan<byte> data)
    {
        data.CopyTo(GetSpan(data.Length));
        WrittenCount += data.Length;
    }

    private void EnsureFree(int sizeHint)
    {
        var needed = Math.Max(sizeHint, 1);
        if (_buffer.Length - WrittenCount >= needed)
        {
            return;
        }

        var newSize = Math.Max(_buffer.Length * 2, WrittenCount + needed);
        Array.Resize(ref _buffer, newSize);
    }
}
