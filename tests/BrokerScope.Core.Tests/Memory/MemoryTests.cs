using BrokerScope.Core.Memory;

namespace BrokerScope.Core.Tests.Memory;

public class ChunkedArrayTests
{
    [Fact]
    public void Grows_in_chunks_and_keeps_values()
    {
        ChunkedArray<int> array = new ChunkedArray<int>();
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
        for (int length = 0; length <= PayloadArena.MaxPooledBlockSize; length++)
        {
            int cls = PayloadArena.GetClassIndex(length);
            int size = PayloadArena.GetClassSize(cls);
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
        PayloadArena arena = new PayloadArena();
        PayloadHandle a = arena.Allocate(100);
        Assert.Equal(PayloadArena.GetClassSize(PayloadArena.GetClassIndex(100)), arena.AllocatedBytes);
        Assert.Equal(PayloadArena.SlabSize, arena.ReservedBytes);
        arena.GetSpan(a, 100).Fill(1);
        arena.Free(a);
        Assert.Equal(0, arena.AllocatedBytes);

        PayloadHandle b = arena.Allocate(100);
        Assert.Equal(a, b);
    }

    [Fact]
    public void Empty_slabs_are_shared_between_classes()
    {
        PayloadArena arena = new PayloadArena();
        List<PayloadHandle> handles = new List<PayloadHandle>();
        for (int i = 0; i < 48; i++)
        {
            handles.Add(arena.Allocate(PayloadArena.MaxPooledBlockSize)); // 3 slabs
        }

        handles.ForEach(arena.Free);
        for (int i = 0; i < 3 * 1024; i++)
        {
            arena.Allocate(1000); // 1 KiB class: 1024 per slab, reuses the 3 empty slabs
        }

        Assert.Equal(3L * PayloadArena.SlabSize, arena.ReservedBytes);
    }

    [Fact]
    public void Empty_slabs_beyond_retention_are_released_and_indices_reused()
    {
        PayloadArena arena = new PayloadArena();
        int slabs = PayloadArena.MaxRetainedEmptySlabs + 2;
        List<PayloadHandle> handles = new List<PayloadHandle>();
        for (int i = 0; i < slabs * 16; i++)
        {
            handles.Add(arena.Allocate(PayloadArena.MaxPooledBlockSize));
        }

        handles.ForEach(arena.Free);
        Assert.Equal(0, arena.AllocatedBytes);
        Assert.Equal((long)PayloadArena.MaxRetainedEmptySlabs * PayloadArena.SlabSize, arena.ReservedBytes);

        handles.Clear();
        for (int i = 0; i < slabs * 16; i++)
        {
            handles.Add(arena.Allocate(PayloadArena.MaxPooledBlockSize));
        }

        Assert.Equal((long)slabs * PayloadArena.SlabSize, arena.ReservedBytes);
        Assert.All(handles, h => Assert.InRange(h.Slab, 0, slabs - 1));
    }

    [Fact]
    public void Holes_in_full_and_partial_slabs_are_reused()
    {
        PayloadArena arena = new PayloadArena();
        List<PayloadHandle> handles = new List<PayloadHandle>();
        for (int i = 0; i < 18; i++)
        {
            handles.Add(arena.Allocate(PayloadArena.MaxPooledBlockSize)); // slab 0 full, slab 1 has 2
        }

        arena.Free(handles[3]);  // full slab 0 becomes partial again, at the list head
        arena.Free(handles[5]);
        arena.Free(handles[17]); // slab 1 stays partial
        Assert.Equal(handles[5], arena.Allocate(PayloadArena.MaxPooledBlockSize));
        Assert.Equal(handles[3], arena.Allocate(PayloadArena.MaxPooledBlockSize));
        Assert.Equal(handles[17], arena.Allocate(PayloadArena.MaxPooledBlockSize));
        Assert.Equal(2L * PayloadArena.SlabSize, arena.ReservedBytes);

        for (int i = 16; i < 18; i++)
        {
            arena.Free(handles[i]); // slab 1 empties while slab 0 (full) is not in the list
        }

        arena.Free(handles[0]);
        Assert.Equal(handles[0], arena.Allocate(PayloadArena.MaxPooledBlockSize));
    }

    [Fact]
    public void Emptying_a_slab_in_the_middle_of_the_partial_list_unlinks_it()
    {
        PayloadArena arena = new PayloadArena();
        List<PayloadHandle> handles = new List<PayloadHandle>();
        for (int i = 0; i < 48; i++)
        {
            handles.Add(arena.Allocate(PayloadArena.MaxPooledBlockSize)); // slabs 0, 1, 2 full
        }

        arena.Free(handles[0]);  // list: 0
        arena.Free(handles[16]); // list: 1, 0
        arena.Free(handles[32]); // list: 2, 1, 0
        for (int i = 17; i < 32; i++)
        {
            arena.Free(handles[i]); // slab 1 empties: unlinked between 2 and 0
        }

        Assert.Equal(handles[32], arena.Allocate(PayloadArena.MaxPooledBlockSize));
        Assert.Equal(handles[0], arena.Allocate(PayloadArena.MaxPooledBlockSize));
        Assert.Equal(1, arena.Allocate(PayloadArena.MaxPooledBlockSize).Slab); // from the empty pool
    }

    [Fact]
    public void Slab_table_grows()
    {
        PayloadArena arena = new PayloadArena();
        List<PayloadHandle> handles = new List<PayloadHandle>();
        for (int i = 0; i < 40 * 16; i++)
        {
            handles.Add(arena.Allocate(PayloadArena.MaxPooledBlockSize));
        }

        Assert.Equal(40L * PayloadArena.SlabSize, arena.ReservedBytes);
        arena.GetSpan(handles[^1], 10).Fill(7);
        Assert.Equal(39, handles[^1].Slab);
    }

    [Fact]
    public void Free_list_grows_and_new_slabs_are_added()
    {
        PayloadArena arena = new PayloadArena();
        List<PayloadHandle> handles = new List<PayloadHandle>();
        for (int i = 0; i < 40; i++)
        {
            handles.Add(arena.Allocate(PayloadArena.MaxPooledBlockSize));
        }

        Assert.Equal(3L * PayloadArena.SlabSize, arena.ReservedBytes); // 16 blocks per slab
        foreach (PayloadHandle h in handles)
        {
            arena.Free(h);
        }

        Assert.Equal(0, arena.AllocatedBytes);
        for (int i = 0; i < 40; i++)
        {
            arena.Allocate(PayloadArena.MaxPooledBlockSize);
        }

        Assert.Equal(3L * PayloadArena.SlabSize, arena.ReservedBytes);
    }

    [Fact]
    public void Large_blocks_get_dedicated_arrays_and_reuse_slots()
    {
        PayloadArena arena = new PayloadArena();
        PayloadHandle big = arena.Allocate(100_000);
        Assert.Equal(100_000, arena.AllocatedBytes);
        Assert.Equal(100_000, arena.ReservedBytes);
        Assert.Equal(100_000, arena.GetSpan(big, 100_000).Length);
        arena.Free(big);
        Assert.Equal(0, arena.AllocatedBytes);
        Assert.Equal(0, arena.ReservedBytes);

        PayloadHandle again = arena.Allocate(70_000);
        Assert.Equal(big.Slab, again.Slab);
        PayloadHandle other = arena.Allocate(70_000);
        Assert.NotEqual(again.Slab, other.Slab);
    }

    [Fact]
    public void Negative_length_throws() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new PayloadArena().Allocate(-1));

    [Fact]
    public void Steady_state_allocates_nothing()
    {
        PayloadArena arena = new PayloadArena();
        long bytes = TestUtil.Allocated(() =>
        {
            for (int i = 0; i < 1000; i++)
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
        ReusableBufferWriter writer = new ReusableBufferWriter(1);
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
        ReusableBufferWriter writer = new ReusableBufferWriter(16);
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Advance(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.Advance(17));
    }
}
