using System.Numerics;

namespace BrokerScope.Core.Memory;

/// <summary>
/// Slab allocator for message payloads. Blocks come in size classes
/// (four classes per power of two, so at most 25% internal waste) carved out of
/// 1 MiB slabs. Freed blocks are reused by later allocations of the same class,
/// so steady-state operation allocates nothing. Blocks larger than
/// <see cref="MaxPooledBlockSize"/> get a dedicated array.
/// Not thread-safe.
/// </summary>
internal sealed class PayloadArena
{
    public const int MinBlockSize = 16;
    public const int MaxPooledBlockSize = 64 * 1024;
    internal const int SlabSize = 1024 * 1024;
    internal const int ClassCount = 49;
    private const int LargeClass = 255;

    private readonly List<byte[]> _slabs = [];
    private readonly ClassState[] _classes = new ClassState[ClassCount];
    private readonly List<byte[]?> _large = [];
    private readonly Stack<int> _freeLarge = new();

    public PayloadArena()
    {
        for (var i = 0; i < _classes.Length; i++)
        {
            _classes[i].CurrentSlab = -1;
        }
    }

    /// <summary>Bytes handed out (block sizes, not requested lengths).</summary>
    public long AllocatedBytes { get; private set; }

    /// <summary>Bytes reserved from the GC (slabs plus live large blocks).</summary>
    public long ReservedBytes { get; private set; }

    public static int GetClassIndex(int length)
    {
        if (length <= MinBlockSize)
        {
            return 0;
        }

        var n = (uint)(length - 1);
        var msb = BitOperations.Log2(n);
        var quarter = (int)((n - (1u << msb)) >> (msb - 2));
        return ((msb - 4) * 4) + quarter + 1;
    }

    public static int GetClassSize(int classIndex)
    {
        if (classIndex == 0)
        {
            return MinBlockSize;
        }

        var msb = ((classIndex - 1) / 4) + 4;
        var quarter = (classIndex - 1) % 4;
        return (1 << msb) + ((quarter + 1) << (msb - 2));
    }

    /// <summary>Allocates a block of at least <paramref name="length"/> bytes.</summary>
    public PayloadHandle Allocate(int length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        if (length > MaxPooledBlockSize)
        {
            return AllocateLarge(length);
        }

        var cls = GetClassIndex(length);
        ref var state = ref _classes[cls];
        var size = GetClassSize(cls);
        AllocatedBytes += size;

        if (state.FreeCount > 0)
        {
            var handle = state.Free![--state.FreeCount];
            return new PayloadHandle(cls, handle.Slab, handle.Offset);
        }

        if (state.CurrentSlab < 0 || state.NextOffset + size > SlabSize)
        {
            state.CurrentSlab = _slabs.Count;
            _slabs.Add(new byte[SlabSize]);
            ReservedBytes += SlabSize;
            state.NextOffset = 0;
        }

        var offset = state.NextOffset;
        state.NextOffset += size;
        return new PayloadHandle(cls, state.CurrentSlab, offset);
    }

    public Span<byte> GetSpan(PayloadHandle handle, int length) =>
        handle.Class == LargeClass
            ? _large[handle.Slab].AsSpan(0, length)
            : _slabs[handle.Slab].AsSpan(handle.Offset, length);

    public void Free(PayloadHandle handle)
    {
        if (handle.Class == LargeClass)
        {
            var array = _large[handle.Slab]!;
            AllocatedBytes -= array.Length;
            ReservedBytes -= array.Length;
            _large[handle.Slab] = null;
            _freeLarge.Push(handle.Slab);
            return;
        }

        ref var state = ref _classes[handle.Class];
        AllocatedBytes -= GetClassSize(handle.Class);
        state.Free ??= new PayloadHandle[16];
        if (state.FreeCount == state.Free.Length)
        {
            Array.Resize(ref state.Free, state.Free.Length * 2);
        }

        state.Free[state.FreeCount++] = handle;
    }

    private PayloadHandle AllocateLarge(int length)
    {
        var array = new byte[length];
        AllocatedBytes += length;
        ReservedBytes += length;
        if (_freeLarge.TryPop(out var index))
        {
            _large[index] = array;
        }
        else
        {
            index = _large.Count;
            _large.Add(array);
        }

        return new PayloadHandle(LargeClass, index, 0);
    }

    private struct ClassState
    {
        public PayloadHandle[]? Free;
        public int FreeCount;
        public int CurrentSlab;
        public int NextOffset;
    }
}

/// <summary>Reference to a block inside a <see cref="PayloadArena"/>.</summary>
internal readonly record struct PayloadHandle(int Class, int Slab, int Offset);
