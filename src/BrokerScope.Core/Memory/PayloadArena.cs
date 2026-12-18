using System.Buffers.Binary;
using System.Numerics;

namespace BrokerScope.Core.Memory;

/// <summary>
/// Slab allocator for message payloads. Blocks come in size classes
/// (four classes per power of two, so at most 25% internal waste) carved out of
/// 1 MiB slabs. A slab serves one class while it holds blocks; each slab keeps
/// its own free list (stored inside the freed blocks). A slab whose last block
/// is freed returns to a shared pool usable by any class; empty slabs beyond
/// <see cref="MaxRetainedEmptySlabs"/> are released to the GC, so reserved
/// memory follows allocated memory when payload sizes shift. Steady-state
/// operation allocates nothing. Blocks larger than
/// <see cref="MaxPooledBlockSize"/> get a dedicated array.
/// Not thread-safe.
/// </summary>
internal sealed class PayloadArena
{
    public const int MinBlockSize = 16;
    public const int MaxPooledBlockSize = 64 * 1024;
    internal const int SlabSize = 1024 * 1024;
    internal const int ClassCount = 49;
    internal const int MaxRetainedEmptySlabs = 4;
    private const int LargeClass = 255;
    private const int Nil = -1;

    private readonly int[] _partialHead = new int[ClassCount];
    private readonly Stack<int> _emptySlabs = new();
    private readonly Stack<int> _unusedSlabIndices = new();
    private readonly List<byte[]?> _large = [];
    private readonly Stack<int> _freeLarge = new();
    private Slab[] _slabs = new Slab[16];
    private int _slabCount;

    public PayloadArena() => Array.Fill(_partialHead, Nil);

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

        uint n = (uint)(length - 1);
        int msb = BitOperations.Log2(n);
        int quarter = (int)((n - (1u << msb)) >> (msb - 2));
        return ((msb - 4) * 4) + quarter + 1;
    }

    public static int GetClassSize(int classIndex)
    {
        if (classIndex == 0)
        {
            return MinBlockSize;
        }

        int msb = ((classIndex - 1) / 4) + 4;
        int quarter = (classIndex - 1) % 4;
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

        int cls = GetClassIndex(length);
        int size = GetClassSize(cls);
        AllocatedBytes += size;

        int index = _partialHead[cls];
        if (index == Nil)
        {
            index = AcquireSlab();
            AddPartial(cls, index);
        }

        ref Slab slab = ref _slabs[index];
        int offset;
        if (slab.FreeHead != Nil)
        {
            offset = slab.FreeHead;
            slab.FreeHead = BinaryPrimitives.ReadInt32LittleEndian(slab.Data.AsSpan(offset));
        }
        else
        {
            offset = slab.Bump;
            slab.Bump += size;
        }

        slab.Live++;
        if (slab.FreeHead == Nil && slab.Bump + size > SlabSize)
        {
            RemovePartial(cls, index);
        }

        return new PayloadHandle(cls, index, offset);
    }

    public Span<byte> GetSpan(PayloadHandle handle, int length) =>
        handle.Class == LargeClass
            ? _large[handle.Slab].AsSpan(0, length)
            : _slabs[handle.Slab].Data.AsSpan(handle.Offset, length);

    public void Free(PayloadHandle handle)
    {
        if (handle.Class == LargeClass)
        {
            byte[] array = _large[handle.Slab]!;
            AllocatedBytes -= array.Length;
            ReservedBytes -= array.Length;
            _large[handle.Slab] = null;
            _freeLarge.Push(handle.Slab);
            return;
        }

        AllocatedBytes -= GetClassSize(handle.Class);
        ref Slab slab = ref _slabs[handle.Slab];
        if (--slab.Live == 0)
        {
            // Its first freed block put the slab in the partial list.
            RemovePartial(handle.Class, handle.Slab);
            ReleaseSlab(handle.Slab);
            return;
        }

        BinaryPrimitives.WriteInt32LittleEndian(slab.Data.AsSpan(handle.Offset), slab.FreeHead);
        slab.FreeHead = handle.Offset;
        if (!slab.InPartial)
        {
            AddPartial(handle.Class, handle.Slab);
        }
    }

    private int AcquireSlab()
    {
        if (!_emptySlabs.TryPop(out int index))
        {
            if (!_unusedSlabIndices.TryPop(out index))
            {
                index = _slabCount++;
                if (index == _slabs.Length)
                {
                    Array.Resize(ref _slabs, _slabs.Length * 2);
                }
            }

            _slabs[index].Data = new byte[SlabSize];
            ReservedBytes += SlabSize;
        }

        ref Slab slab = ref _slabs[index];
        slab.Live = 0;
        slab.FreeHead = Nil;
        slab.Bump = 0;
        return index;
    }

    private void ReleaseSlab(int index)
    {
        if (_emptySlabs.Count < MaxRetainedEmptySlabs)
        {
            _emptySlabs.Push(index);
            return;
        }

        _slabs[index].Data = null;
        ReservedBytes -= SlabSize;
        _unusedSlabIndices.Push(index);
    }

    private void AddPartial(int cls, int index)
    {
        ref Slab slab = ref _slabs[index];
        int head = _partialHead[cls];
        slab.Prev = Nil;
        slab.Next = head;
        slab.InPartial = true;
        if (head != Nil)
        {
            _slabs[head].Prev = index;
        }

        _partialHead[cls] = index;
    }

    private void RemovePartial(int cls, int index)
    {
        ref Slab slab = ref _slabs[index];
        if (slab.Prev != Nil)
        {
            _slabs[slab.Prev].Next = slab.Next;
        }
        else
        {
            _partialHead[cls] = slab.Next;
        }

        if (slab.Next != Nil)
        {
            _slabs[slab.Next].Prev = slab.Prev;
        }

        slab.InPartial = false;
    }

    private PayloadHandle AllocateLarge(int length)
    {
        byte[] array = new byte[length];
        AllocatedBytes += length;
        ReservedBytes += length;
        if (_freeLarge.TryPop(out int index))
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

    private struct Slab
    {
        public byte[]? Data;
        public int Live;
        public int FreeHead;
        public int Bump;
        public int Prev;
        public int Next;
        public bool InPartial;
    }
}

/// <summary>Reference to a block inside a <see cref="PayloadArena"/>.</summary>
internal readonly record struct PayloadHandle(int Class, int Slab, int Offset);
