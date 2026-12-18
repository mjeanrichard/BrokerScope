namespace BrokerScope.Core.Memory;

/// <summary>
/// Growable array split into fixed-size chunks. Growing never copies existing
/// elements and never allocates one huge array, which keeps 1M+ element
/// collections cheap for the GC. Elements are accessed by reference.
/// </summary>
internal sealed class ChunkedArray<T>
{
    internal const int ChunkShift = 12;
    internal const int ChunkSize = 1 << ChunkShift;
    private const int ChunkMask = ChunkSize - 1;

    private T[][] _chunks = new T[4][];
    private int _chunkCount;

    /// <summary>Number of elements that can be addressed without growing.</summary>
    public long Capacity => (long)_chunkCount << ChunkShift;

    /// <summary>Indexed by <see langword="long"/> so byte arrays may exceed 2 GB.</summary>
    public ref T this[long index] => ref _chunks[index >> ChunkShift][index & ChunkMask];

    /// <summary>Makes sure indices <c>[0, count)</c> are addressable.</summary>
    public void EnsureCapacity(long count)
    {
        while (Capacity < count)
        {
            if (_chunkCount == _chunks.Length)
            {
                Array.Resize(ref _chunks, _chunks.Length * 2);
            }

            _chunks[_chunkCount++] = new T[ChunkSize];
        }
    }

    /// <summary>Approximate bytes held by the chunks (element storage only).</summary>
    public long GetAllocatedBytes(int elementSize) => Capacity * elementSize;
}
