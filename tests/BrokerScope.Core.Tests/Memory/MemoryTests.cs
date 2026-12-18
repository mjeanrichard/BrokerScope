using BrokerScope.Core.Memory;

namespace BrokerScope.Core.Tests.Memory;

public class ChunkedArrayTests
{
    [Fact]
    public void Grows_in_chunks_and_keeps_values()
    {
        var array = new ChunkedArray<int>();
        Assert.Equal(0, array.Capacity);
        array.EnsureCapacity(1);
        Assert.Equal(ChunkedArray<int>.ChunkSize, array.Capacity);

        array[5] = 42;
        array.EnsureCapacity((ChunkedArray<int>.ChunkSize * 5) + 1); // forces chunk table resize
        Assert.Equal(42, array[5]);
        Assert.Equal(ChunkedArray<int>.ChunkSize * 6, array.Capacity);

        array[(ChunkedArray<int>.ChunkSize * 5) + 1] = 7;
        Assert.Equal(7, array[(ChunkedArray<int>.ChunkSize * 5) + 1]);
        Assert.Equal(array.Capacity * 4L, array.GetAllocatedBytes(4));
    }
}

public class PayloadArenaTests
{
    [Fact]
    public void Class_sizes_cover_every_length_with_at_most_25_percent_waste()
    {
        for (var length = 0; length <= PayloadArena.MaxPooledBlockSize; length++)
        {
            var cls = PayloadArena.GetClassIndex(length);
            var size = PayloadArena.GetClassSize(cls);
            Assert.True(size >= length);
            Assert.InRange(cls, 0, PayloadArena.ClassCount - 1);
            if (cls > 0)
            {
                Assert.True(PayloadArena.GetClassSize(cls - 1) < length);
                Assert.True(size <= length * 1.25 + 4);
            }
        }
    }

    [Fact]
    public void Freed_blocks_are_reused()
    {
        var arena = new PayloadArena();
        var a = arena.Allocate(100);
        Assert.Equal(PayloadArena.GetClassSize(PayloadArena.GetClassIndex(100)), arena.AllocatedBytes);
        Assert.Equal(PayloadArena.SlabSize, arena.ReservedBytes);
        arena.GetSpan(a, 100).Fill(1);
        arena.Free(a);
        Assert.Equal(0, arena.AllocatedBytes);

        var b = arena.Allocate(100);
        Assert.Equal(a, b);
    }

    [Fact]
    public void Free_list_grows_and_new_slabs_are_added()
    {
        var arena = new PayloadArena();
        var handles = new List<PayloadHandle>();
        for (var i = 0; i < 40; i++)
        {
            handles.Add(arena.Allocate(PayloadArena.MaxPooledBlockSize));
        }

        Assert.Equal(3L * PayloadArena.SlabSize, arena.ReservedBytes); // 16 blocks per slab
        foreach (var h in handles)
        {
            arena.Free(h);
        }

        Assert.Equal(0, arena.AllocatedBytes);
        for (var i = 0; i < 40; i++)
        {
            arena.Allocate(PayloadArena.MaxPooledBlockSize);
        }

        Assert.Equal(3L * PayloadArena.SlabSize, arena.ReservedBytes);
    }

    [Fact]
    public void Large_blocks_get_dedicated_arrays_and_reuse_slots()
    {
        var arena = new PayloadArena();
        var big = arena.Allocate(100_000);
        Assert.Equal(100_000, arena.AllocatedBytes);
        Assert.Equal(100_000, arena.ReservedBytes);
        Assert.Equal(100_000, arena.GetSpan(big, 100_000).Length);
        arena.Free(big);
        Assert.Equal(0, arena.AllocatedBytes);
        Assert.Equal(0, arena.ReservedBytes);

        var again = arena.Allocate(70_000);
        Assert.Equal(big.Slab, again.Slab);
        var other = arena.Allocate(70_000);
        Assert.NotEqual(again.Slab, other.Slab);
    }

    [Fact]
    public void Negative_length_throws() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new PayloadArena().Allocate(-1));

    [Fact]
    public void Steady_state_allocates_nothing()
    {
        var arena = new PayloadArena();
        var bytes = TestUtil.Allocated(() =>
        {
            for (var i = 0; i < 1000; i++)
            {
                arena.Free(arena.Allocate(1000));
            }
        });
        Assert.Equal(0, bytes);
    }
}

public class ReusableBufferWriterTests
{
    [Fact]
    public void Writes_grow_and_clear_reuses()
    {
        var writer = new ReusableBufferWriter(1);
        Assert.Equal(16, writer.Capacity);
        writer.Write(new byte[20]);
        Assert.Equal(20, writer.WrittenCount);
        Assert.True(writer.Capacity >= 20);
        writer.GetMemory(5).Span[0] = 9;
        writer.Advance(1);
        Assert.Equal(9, writer.WrittenSpan[20]);
        Assert.Equal(21, writer.WrittenMemory.Length);
        Assert.False(writer.GetSpan().IsEmpty);
        writer.Clear();
        Assert.Equal(0, writer.WrittenCount);
    }

    [Fact]
    public void Advance_validates()
    {
        var writer = new ReusableBufferWriter(16);
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Advance(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Advance(17));
    }
}
