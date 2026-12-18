using System.Text;
using BrokerScope.Core.Ingest;
using BrokerScope.Core.Memory;
using BrokerScope.Core.Messages;
using BrokerScope.Core.Recording;
using BrokerScope.Core.Topics;

namespace BrokerScope.Core.Tests.Recording;

public class RecordingFileSetTests
{
    private static RecordingFileSet Create(string dir, RecordingOptions options, bool sidecars = true) =>
        new(dir, i => $"{i:D6}.jsonl", sidecars, skipExisting: true, options);

    [Fact]
    public void Rolls_over_by_size_and_writes_sidecars()
    {
        using TempDir tmp = new TempDir();
        using (RecordingFileSet files = Create(tmp.Path, new RecordingOptions { MaxFileBytes = 25, WriteBufferBytes = 16 }))
        {
            files.Append(TestUtil.Utf8("0123456789\n"), 100, 1, "a");
            files.Append(TestUtil.Utf8("0123456789\n"), 200, 2, "b");
            Assert.Equal(22, files.FileBytes);
            files.Append(TestUtil.Utf8("0123456789\n"), 300, 1, "a"); // exceeds 25 -> new file
            Assert.Equal(1, files.FilesCompleted);
            Assert.EndsWith("000002.jsonl", files.CurrentPath, StringComparison.Ordinal);
            files.Append(TestUtil.Utf8(new string('x', 40) + "\n"), 400, 1, "a"); // larger than buffer
            Assert.Equal(2, files.FilesCompleted); // 11 + 41 > 25 -> rolls again
        }

        RecordingFileInfo info1 = RecordingReader.ReadSidecar(tmp.Combine("000001.meta.json"));
        Assert.Equal("000001.jsonl", info1.File);
        Assert.Equal(2, info1.Count);
        Assert.Equal(22, info1.Bytes);
        Assert.Equal(["a", "b"], info1.Topics);
        Assert.Equal(new DateTime(100, DateTimeKind.Utc), info1.First);
        Assert.Equal(new DateTime(200, DateTimeKind.Utc), info1.Last);
        Assert.Equal(41, new FileInfo(tmp.Combine("000003.jsonl")).Length);
        Assert.Equal(11, new FileInfo(tmp.Combine("000002.jsonl")).Length);
    }

    [Fact]
    public void Sidecar_time_range_is_min_and_max()
    {
        using TempDir tmp = new TempDir();
        using (RecordingFileSet files = Create(tmp.Path, new RecordingOptions()))
        {
            files.Append(TestUtil.Utf8("x\n"), 200, 1, "a");
            files.Append(TestUtil.Utf8("x\n"), 100, 1, "a"); // other connection's clock / clock jump
            files.Append(TestUtil.Utf8("x\n"), 150, 1, "a");
        }

        RecordingFileInfo info = RecordingReader.ReadSidecar(tmp.Combine("000001.meta.json"));
        Assert.Equal(new DateTime(100, DateTimeKind.Utc), info.First);
        Assert.Equal(new DateTime(200, DateTimeKind.Utc), info.Last);
    }

    [Fact]
    public void Rolls_over_by_message_count_and_skips_existing_files()
    {
        using TempDir tmp = new TempDir();
        File.WriteAllText(tmp.Combine("000001.jsonl"), "existing");
        using (RecordingFileSet files = Create(tmp.Path, new RecordingOptions { MaxFileBytes = 0, MaxFileMessages = 2 }, sidecars: false))
        {
            for (int i = 0; i < 5; i++)
            {
                files.Append(TestUtil.Utf8("x\n"), i, 0, "t");
            }
        }

        Assert.Equal("existing", File.ReadAllText(tmp.Combine("000001.jsonl")));
        Assert.Equal("x\nx\n", File.ReadAllText(tmp.Combine("000002.jsonl")));
        Assert.Equal("x\n", File.ReadAllText(tmp.Combine("000004.jsonl")));
        Assert.Empty(Directory.GetFiles(tmp.Path, "*.meta.json"));
    }

    [Fact]
    public void Sidecar_with_many_topics_is_streamed()
    {
        using TempDir tmp = new TempDir();
        using (RecordingFileSet files = Create(tmp.Path, new RecordingOptions()))
        {
            for (int i = 0; i < 5000; i++)
            {
                files.Append(TestUtil.Utf8("x\n"), i, i, $"some/longer/topic/name/{i}");
            }
        }

        RecordingFileInfo info = RecordingReader.ReadSidecar(tmp.Combine("000001.meta.json"));
        Assert.Equal(5000, info.Topics.Count);
        Assert.Equal("some/longer/topic/name/4999", info.Topics[^1]);
    }

    [Fact]
    public void Dispose_without_writes_creates_nothing()
    {
        using TempDir tmp = new TempDir();
        string dir = tmp.Combine("sub");
        Create(dir, new RecordingOptions()).Dispose();
        Assert.False(Directory.Exists(dir));
    }
}

public class RecordingSinkTests
{
    private sealed class FaultySink(bool failWrite = false, bool failFlush = false, bool failClose = false)
        : RecordingSink(new RecordingOptions { FreeSpaceProbe = _ => long.MaxValue }, ".", -1)
    {
        public int Closed { get; private set; }

        protected override long WriteCore(in RecordedMessage message) =>
            failWrite ? throw new IOException("write") : 0;

        protected override void FlushCore()
        {
            if (failFlush)
            {
                throw new UnauthorizedAccessException("flush");
            }
        }

        protected override void CloseCore()
        {
            Closed++;
            if (failClose)
            {
                throw new IOException("close");
            }
        }
    }

    [Fact]
    public void Io_errors_fault_the_recording()
    {
        FaultySink sink = new FaultySink(failWrite: true);
        sink.Write(TestUtil.Message("t", []));
        Assert.Equal(RecordingStatus.Faulted, sink.Status);
        Assert.IsType<IOException>(sink.Error);
        Assert.Equal(1, sink.Closed);
        sink.Write(TestUtil.Message("t", [])); // ignored
        sink.EndBatch(); // ignored
        sink.Complete(); // no-op
        Assert.Equal(1, sink.Closed);

        FaultySink flush = new FaultySink(failFlush: true);
        flush.Write(TestUtil.Message("t", []));
        Assert.Equal(0, flush.MessagesWritten); // WriteCore returned 0
        flush.EndBatch();
        Assert.Equal(RecordingStatus.Faulted, flush.Status);
        Assert.IsType<UnauthorizedAccessException>(flush.Error);

        FaultySink close = new FaultySink(failClose: true);
        close.Dispose();
        Assert.Equal(RecordingStatus.Faulted, close.Status);
        Assert.Equal("close", close.Error!.Message);

        FaultySink both = new FaultySink(failWrite: true, failClose: true);
        both.Write(TestUtil.Message("t", []));
        Assert.Equal("write", both.Error!.Message);

        FaultySink ok = new FaultySink();
        ok.EndBatch();
        ok.Complete();
        Assert.Equal(RecordingStatus.Completed, ok.Status);
        Assert.Null(ok.Error);
    }

    private sealed class BuggySink()
        : RecordingSink(new RecordingOptions { FreeSpaceProbe = _ => long.MaxValue }, ".", -1)
    {
        protected override long WriteCore(in RecordedMessage message) => throw new InvalidOperationException("bug");

        protected override void FlushCore()
        {
        }

        protected override void CloseCore() => throw new InvalidOperationException("close bug");
    }

    [Fact]
    public void Any_exception_faults_the_recording()
    {
        BuggySink sink = new BuggySink();
        sink.Write(TestUtil.Message("t", []));
        Assert.Equal(RecordingStatus.Faulted, sink.Status);
        Assert.Equal("bug", sink.Error!.Message);
    }

    [Fact]
    public void Validates_arguments()
    {
        Assert.Throws<ArgumentNullException>(() => new PerSubscriptionRecordingSink(null!));
    }

    [Fact]
    public void Stops_when_disk_space_is_low()
    {
        using TempDir tmp = new TempDir();
        long free = 10_000;
        RecordingOptions options = new RecordingOptions { MinFreeDiskBytes = 5_000, DiskCheckIntervalBytes = 100, FreeSpaceProbe = _ => free };
        using SingleFileRecordingSink sink = new SingleFileRecordingSink(tmp.Combine("rec.jsonl"), options);
        sink.Write(TestUtil.Message("t", new byte[50]));
        sink.Write(TestUtil.Message("t", new byte[50]));
        Assert.Equal(RecordingStatus.Recording, sink.Status);
        free = 1_000;
        sink.Write(TestUtil.Message("t", new byte[50])); // check happens (>=100 bytes since last)
        Assert.Equal(RecordingStatus.StoppedLowDiskSpace, sink.Status);
        Assert.Equal(2, sink.MessagesWritten);
        Assert.EndsWith("rec.000001.jsonl", sink.CurrentPath, StringComparison.Ordinal);
        Assert.Equal(2, RecordingReader.ReadFile(sink.CurrentPath!).Count());
        Assert.True(sink.BytesWritten > 100);
    }

    [Fact]
    public void Default_probe_reports_free_space() =>
        Assert.True(RecordingOptions.GetFreeSpace(Path.GetTempPath()) > 0);

    [Fact]
    public void Path_that_cannot_be_created_faults()
    {
        using TempDir tmp = new TempDir();
        File.WriteAllText(tmp.Combine("blocker"), "file, not a folder");
        using SingleFileRecordingSink sink = new SingleFileRecordingSink(tmp.Combine("blocker", "rec.jsonl"), new RecordingOptions { FreeSpaceProbe = _ => long.MaxValue });
        sink.Write(TestUtil.Message("t", []));
        Assert.Equal(RecordingStatus.Faulted, sink.Status);
        Assert.NotNull(sink.Error);
    }
}

public class SingleFileRecordingSinkTests
{
    [Fact]
    public void Writes_one_file_in_order_with_subscriptions()
    {
        using TempDir tmp = new TempDir();
        string path = tmp.Combine("rec.jsonl");
        SubscriptionSet subs = SubscriptionSet.Empty.With(["a/#", "b"]);
        using (SingleFileRecordingSink sink = new SingleFileRecordingSink(path, new RecordingOptions { MaxFileBytes = 0, FreeSpaceProbe = _ => long.MaxValue }))
        {
            Assert.Null(sink.CurrentPath);
            sink.Write(TestUtil.Message("a/1", TestUtil.Utf8("one"), mask: 1, subscriptions: subs));
            sink.Write(TestUtil.Message("b", TestUtil.Utf8("two"), mask: 2, subscriptions: subs, retain: true, qos: 2));
            sink.Write(TestUtil.Message("c", TestUtil.Utf8("three"), mask: 0, subscriptions: subs, connectionIndex: 1, connection: "other"));
            sink.EndBatch();
            Assert.Equal(path, sink.CurrentPath);
            Assert.Equal(3, sink.MessagesWritten);
        }

        List<RecordingEntry> entries = RecordingReader.ReadFile(path).ToList();
        Assert.Equal(["a/1", "b", "c"], entries.Select(e => e.Topic));
        Assert.Equal(["a/#"], entries[0].Subscriptions);
        Assert.Equal(["b"], entries[1].Subscriptions);
        Assert.Empty(entries[2].Subscriptions);
        Assert.True(entries[1].Retain);
        Assert.Equal(2, entries[1].Qos);
        Assert.Equal("other", entries[2].Connection);
        Assert.Equal(new DateTime(TestUtil.Ticks, DateTimeKind.Utc), entries[0].Timestamp);
    }

    [Fact]
    public void Rolls_over_with_numbered_names_and_filters_connection()
    {
        using TempDir tmp = new TempDir();
        RecordingOptions options = new RecordingOptions { MaxFileMessages = 2, FreeSpaceProbe = _ => long.MaxValue };
        using (SingleFileRecordingSink sink = new SingleFileRecordingSink(tmp.Combine("rec.jsonl"), options, connectionIndex: 1))
        {
            for (int i = 0; i < 5; i++)
            {
                sink.Write(TestUtil.Message("t", TestUtil.Utf8($"{i}"), connectionIndex: 1));
                sink.Write(TestUtil.Message("t", TestUtil.Utf8("ignored"), connectionIndex: 0));
            }
        }

        Assert.Equal(["rec.000001.jsonl", "rec.000002.jsonl", "rec.000003.jsonl"], Directory.GetFiles(tmp.Path).Select(Path.GetFileName).Order());
        Assert.DoesNotContain(Directory.GetFiles(tmp.Path).SelectMany(RecordingReader.ReadFile), e => e.Connection != "conn" || Encoding.UTF8.GetString(e.Payload) == "ignored");
    }

    [Fact]
    public void Existing_file_is_refused_without_rollover()
    {
        using TempDir tmp = new TempDir();
        string path = tmp.Combine("r.jsonl");
        File.WriteAllText(path, "keep");
        Assert.Throws<IOException>(() => new SingleFileRecordingSink(path));
        Assert.Equal("keep", File.ReadAllText(path));

        RecordingOptions options = new RecordingOptions { MaxFileBytes = 0, FreeSpaceProbe = _ => long.MaxValue };
        string later = tmp.Combine("later.jsonl");
        using SingleFileRecordingSink sink = new SingleFileRecordingSink(later, options);
        File.WriteAllText(later, "created after the sink");
        sink.Write(TestUtil.Message("t", [])); // must fault, not loop
        Assert.Equal(RecordingStatus.Faulted, sink.Status);
        Assert.IsType<IOException>(sink.Error);
        Assert.Equal("created after the sink", File.ReadAllText(later));
    }

    [Fact]
    public void Existing_files_are_skipped_with_rollover()
    {
        using TempDir tmp = new TempDir();
        File.WriteAllText(tmp.Combine("r.000001.jsonl"), "keep");
        RecordingOptions options = new RecordingOptions { MaxFileMessages = 10, FreeSpaceProbe = _ => long.MaxValue };
        using SingleFileRecordingSink sink = new SingleFileRecordingSink(tmp.Combine("r.jsonl"), options);
        sink.Write(TestUtil.Message("t", []));
        Assert.EndsWith("r.000002.jsonl", sink.CurrentPath, StringComparison.Ordinal);
    }

    [Fact]
    public void Default_options_do_not_roll_over()
    {
        using TempDir tmp = new TempDir();
        using SingleFileRecordingSink sink = new SingleFileRecordingSink(tmp.Combine("r.jsonl"));
        Assert.Null(sink.CurrentPath);
    }
}

public class PerSubscriptionRecordingSinkTests
{
    [Fact]
    public void Writes_each_matching_subscription_folder()
    {
        using TempDir tmp = new TempDir();
        SubscriptionSet subs = SubscriptionSet.Empty.With(["plant/#", "plant/+/temp", "other/#"]);
        RecordingOptions options = new RecordingOptions { FreeSpaceProbe = _ => long.MaxValue };
        using (PerSubscriptionRecordingSink sink = new PerSubscriptionRecordingSink(tmp.Path, options))
        {
            Assert.Equal(Path.GetFullPath(tmp.Path), sink.Directory);
            sink.Write(TestUtil.Message("plant/l1/temp", TestUtil.Utf8("21"), topicId: 1, mask: subs.Match("plant/l1/temp"), subscriptions: subs));
            sink.Write(TestUtil.Message("plant/l1/state", TestUtil.Utf8("on"), topicId: 2, mask: subs.Match("plant/l1/state"), subscriptions: subs));
            sink.Write(TestUtil.Message("nomatch", TestUtil.Utf8("x"), topicId: 3, mask: 0, subscriptions: subs));
            Assert.Equal(1, sink.UnmatchedCount);
            Assert.Equal(2, sink.MessagesWritten);
            sink.EndBatch();
        }

        string all = Path.Combine(tmp.Path, "plant%2F%23");
        string temp = Path.Combine(tmp.Path, "plant%2F%2B%2Ftemp");
        Assert.Equal("plant/#", RecordingReader.ReadSubscriptionFilter(all));
        Assert.Equal("plant/+/temp", RecordingReader.ReadSubscriptionFilter(temp));
        Assert.False(Directory.Exists(Path.Combine(tmp.Path, "other%2F%23")));

        Assert.Equal(["plant/l1/temp", "plant/l1/state"], RecordingReader.GetDataFiles(all).SelectMany(RecordingReader.ReadFile).Select(e => e.Topic));
        Assert.Equal(["plant/l1/temp"], RecordingReader.GetDataFiles(temp).SelectMany(RecordingReader.ReadFile).Select(e => e.Topic));
        Assert.All(RecordingReader.GetDataFiles(all).SelectMany(RecordingReader.ReadFile), e => Assert.Empty(e.Subscriptions));

        RecordingFileInfo meta = RecordingReader.ReadSidecar(Path.Combine(all, "000001.meta.json"));
        Assert.Equal(2, meta.Count);
        Assert.Equal(["plant/l1/temp", "plant/l1/state"], meta.Topics);
    }

    [Fact]
    public void Failing_stream_does_not_keep_others_from_closing()
    {
        using TempDir tmp = new TempDir();
        SubscriptionSet subs = SubscriptionSet.Empty.With(["a", "b"]);
        RecordingOptions options = new RecordingOptions { FreeSpaceProbe = _ => long.MaxValue };
        PerSubscriptionRecordingSink sink = new PerSubscriptionRecordingSink(tmp.Path, options);
        sink.Write(TestUtil.Message("a", TestUtil.Utf8("1"), topicId: 1, mask: subs.Match("a"), subscriptions: subs));
        sink.Write(TestUtil.Message("b", TestUtil.Utf8("2"), topicId: 2, mask: subs.Match("b"), subscriptions: subs));
        Directory.CreateDirectory(tmp.Combine("a", "000001.meta.json")); // sidecar of "a" cannot be written
        sink.Complete();

        Assert.Equal(RecordingStatus.Faulted, sink.Status);
        Assert.NotNull(sink.Error);
        Assert.Equal(1, RecordingReader.ReadSidecar(tmp.Combine("b", "000001.meta.json")).Count);
        Assert.Equal(["2"], RecordingReader.ReadFile(tmp.Combine("b", "000001.jsonl")).Select(e => Encoding.UTF8.GetString(e.Payload)));
    }

    [Fact]
    public void Filters_differing_only_by_case_get_separate_folders()
    {
        using TempDir tmp = new TempDir();
        SubscriptionSet subs = SubscriptionSet.Empty.With(["Plant/#", "plant/#"]);
        RecordingOptions options = new RecordingOptions { FreeSpaceProbe = _ => long.MaxValue };
        using (PerSubscriptionRecordingSink sink = new PerSubscriptionRecordingSink(tmp.Path, options))
        {
            sink.Write(TestUtil.Message("Plant/a", TestUtil.Utf8("1"), mask: subs.Match("Plant/a"), subscriptions: subs));
            sink.Write(TestUtil.Message("plant/a", TestUtil.Utf8("2"), mask: subs.Match("plant/a"), subscriptions: subs));
        }

        string upper = Path.Combine(tmp.Path, "Plant%2F%23");
        string lower = Path.Combine(tmp.Path, "plant%2F%23~2");
        Assert.Equal("Plant/#", RecordingReader.ReadSubscriptionFilter(upper));
        Assert.Equal("plant/#", RecordingReader.ReadSubscriptionFilter(lower));
        Assert.Equal(["Plant/a"], RecordingReader.GetDataFiles(upper).SelectMany(RecordingReader.ReadFile).Select(e => e.Topic));
        Assert.Equal(["plant/a"], RecordingReader.GetDataFiles(lower).SelectMany(RecordingReader.ReadFile).Select(e => e.Topic));
    }

    [Theory]
    [InlineData(null, false)]                  // folder without subscription.json
    [InlineData("not json", false)]
    [InlineData("{}", false)]                  // no filter
    [InlineData("{\"filter\":1}", false)]      // filter is not a string
    [InlineData("{\"filter\":\"x/#\"}", true)] // same filter: continues in the folder
    public void Existing_folders_are_reused_only_for_the_same_filter(string? subscriptionJson, bool reused)
    {
        using TempDir tmp = new TempDir();
        string existing = Directory.CreateDirectory(Path.Combine(tmp.Path, "x%2F%23")).FullName;
        if (subscriptionJson is not null)
        {
            File.WriteAllText(Path.Combine(existing, PerSubscriptionRecordingSink.SubscriptionFileName), subscriptionJson);
        }

        File.WriteAllText(Path.Combine(existing, "000001.jsonl"), "old");
        SubscriptionSet subs = SubscriptionSet.Empty.With(["x/#"]);
        using (PerSubscriptionRecordingSink sink = new PerSubscriptionRecordingSink(tmp.Path, new RecordingOptions { FreeSpaceProbe = _ => long.MaxValue }))
        {
            sink.Write(TestUtil.Message("x/1", TestUtil.Utf8("1"), mask: subs.Match("x/1"), subscriptions: subs));
        }

        string folder = reused ? existing : existing + "~2";
        Assert.Equal("x/#", RecordingReader.ReadSubscriptionFilter(folder));
        Assert.Equal("old", File.ReadAllText(Path.Combine(existing, "000001.jsonl")));
        Assert.True(File.Exists(Path.Combine(folder, reused ? "000002.jsonl" : "000001.jsonl")));
    }

    [Fact]
    public void Follows_subscription_changes()
    {
        using TempDir tmp = new TempDir();
        SubscriptionSet s1 = SubscriptionSet.Empty.With(["a/#"]);
        SubscriptionSet s2 = s1.With(["b/#"]); // b takes slot 0
        SubscriptionSet s3 = s2.With(["c/#", "a/#"]); // a returns in another slot
        RecordingOptions options = new RecordingOptions { FreeSpaceProbe = _ => long.MaxValue };
        using (PerSubscriptionRecordingSink sink = new PerSubscriptionRecordingSink(tmp.Path, options))
        {
            sink.Write(TestUtil.Message("a/1", TestUtil.Utf8("1"), mask: s1.Match("a/1"), subscriptions: s1));
            sink.Write(TestUtil.Message("a/1", TestUtil.Utf8("2"), mask: s1.Match("a/1"), subscriptions: s1));
            sink.Write(TestUtil.Message("b/1", TestUtil.Utf8("3"), mask: s2.Match("b/1"), subscriptions: s2));
            Assert.Equal(1, BitOperationsHelper.Slot(s3.Match("a/1")));
            sink.Write(TestUtil.Message("a/1", TestUtil.Utf8("4"), mask: s3.Match("a/1"), subscriptions: s3));
        }

        string a = Path.Combine(tmp.Path, "a%2F%23");
        Assert.Equal(["1", "2", "4"], RecordingReader.GetDataFiles(a).SelectMany(RecordingReader.ReadFile).Select(e => Encoding.UTF8.GetString(e.Payload)));
        Assert.Single(RecordingReader.GetDataFiles(Path.Combine(tmp.Path, "b%2F%23")));
    }

    [Fact]
    public async Task End_to_end_through_pipeline()
    {
        using TempDir tmp = new TempDir();
        using IngestPipeline pipeline = new IngestPipeline();
        IngestProducer producer = pipeline.AddConnection("broker");
        producer.Subscriptions = SubscriptionSet.Empty.With(["sensors/#"]);
        PerSubscriptionRecordingSink sink = new PerSubscriptionRecordingSink(tmp.Path, new RecordingOptions { FreeSpaceProbe = _ => long.MaxValue });
        pipeline.AddSink(sink);
        pipeline.Start();
        for (int i = 0; i < 1000; i++)
        {
            producer.TryWrite($"sensors/{i % 10}", 0, false, [], TestUtil.Utf8($"{{\"v\":{i}}}"));
        }

        while (pipeline.ProcessedCount < 1000)
        {
            await Task.Delay(5);
        }

        await pipeline.RemoveSinkAsync(sink);
        Assert.Equal(RecordingStatus.Completed, sink.Status);
        List<RecordingEntry> entries = RecordingReader.GetDataFiles(Path.Combine(tmp.Path, "sensors%2F%23")).SelectMany(RecordingReader.ReadFile).ToList();
        Assert.Equal(1000, entries.Count);
        Assert.All(entries, e => Assert.Equal("json", e.Encoding));
        Assert.Equal("{\"v\":999}", Encoding.UTF8.GetString(entries[^1].Payload));
    }

    private static class BitOperationsHelper
    {
        public static int Slot(ulong mask) => System.Numerics.BitOperations.TrailingZeroCount(mask);
    }
}

public class RecordingReaderTests
{
    [Fact]
    public void Round_trips_payload_encodings_and_properties()
    {
        using TempDir tmp = new TempDir();
        string path = tmp.Combine("r.jsonl");
        ReusableBufferWriter buffer = new ReusableBufferWriter();
        MessagePropertyWriter w = new MessagePropertyWriter(buffer);
        w.WriteString(MessagePropertyKind.ContentType, "ct");
        w.WriteString(MessagePropertyKind.ResponseTopic, "rt");
        w.WriteBytes(MessagePropertyKind.CorrelationData, [1, 2, 3]);
        w.WriteUInt32(MessagePropertyKind.MessageExpiryInterval, 10);
        w.WriteByte(MessagePropertyKind.PayloadFormatIndicator, 1);
        w.WriteUserProperty("k", "v \"q\"");
        w.WriteUInt32(MessagePropertyKind.SubscriptionIdentifier, 3);
        byte[] props = buffer.WrittenSpan.ToArray();

        byte[][] payloads =
        [
            TestUtil.Utf8("plain"),
            TestUtil.Utf8("with \"escapes\" \n and ünïcode"),
            TestUtil.Utf8("""{"a":[1,2,{"b":"c"}]}"""),
            [0xFF, 0xFE, 0x00],
            [],
        ];

        using (SingleFileRecordingSink sink = new SingleFileRecordingSink(path, new RecordingOptions { MaxFileBytes = 0, FreeSpaceProbe = _ => long.MaxValue }))
        {
            foreach (byte[] p in payloads)
            {
                sink.Write(TestUtil.Message("t", p, properties: props));
            }
        }

        List<RecordingEntry> entries = RecordingReader.ReadFile(path).ToList();
        Assert.Equal(payloads.Length, entries.Count);
        for (int i = 0; i < payloads.Length; i++)
        {
            Assert.Equal(payloads[i], entries[i].Payload);
            Assert.Equal(props, entries[i].Properties);
        }

        Assert.Equal(["utf8", "utf8", "json", "base64", "utf8"], entries.Select(e => e.Encoding));
    }

    [Theory]
    [InlineData(PayloadClassifier.MaxJsonDepth, "json")]
    [InlineData(PayloadClassifier.MaxJsonDepth + 1, "utf8")] // too deep for JSON: stored as text
    public void Deeply_nested_json_reads_back(int depth, string encoding)
    {
        using TempDir tmp = new TempDir();
        string path = tmp.Combine("r.jsonl");
        byte[] payload = TestUtil.Utf8(new string('[', depth) + new string(']', depth));
        using (SingleFileRecordingSink sink = new SingleFileRecordingSink(path, new RecordingOptions { MaxFileBytes = 0, FreeSpaceProbe = _ => long.MaxValue }))
        {
            sink.Write(TestUtil.Message("t", payload));
        }

        RecordingEntry entry = Assert.Single(RecordingReader.ReadFile(path));
        Assert.Equal(encoding, entry.Encoding);
        Assert.Equal(payload, entry.Payload);
    }

    [Fact]
    public void Parses_unknown_fields_and_handles_file_edge_cases()
    {
        using TempDir tmp = new TempDir();
        string path = tmp.Combine("r.jsonl");
        string longPayload = new string('x', 200_000);
        File.WriteAllText(
            path,
            "{\"t\":\"2026-01-01T00:00:00Z\",\"topic\":\"a\",\"extra\":{\"x\":[1]},\"props\":{\"future\":1,\"contentType\":\"c\"},\"payload\":\"1\"}\n\n"
            + $"{{\"topic\":\"b\",\"payload\":\"{longPayload}\"}}\n"
            + "{\"topic\":\"c\"}");

        List<RecordingEntry> entries = RecordingReader.ReadFile(path).ToList();
        Assert.Equal(["a", "b", "c"], entries.Select(e => e.Topic));
        Assert.Equal(200_000, entries[1].Payload.Length);
        Assert.Empty(entries[2].Payload);
        Assert.Equal("utf8", entries[2].Encoding);
        Assert.Equal(string.Empty, entries[2].Connection);
        MessagePropertyReader reader = new MessagePropertyReader(entries[0].Properties);
        Assert.True(reader.MoveNext());
        Assert.Equal(MessagePropertyKind.ContentType, reader.Kind);
    }

    [Fact]
    public void Truncated_last_line_is_ignored()
    {
        using TempDir tmp = new TempDir();
        string path = tmp.Combine("r.jsonl");
        File.WriteAllText(path, "{\"topic\":\"a\"}\n{\"topic\":\"b\",\"pay");
        Assert.Equal(["a"], RecordingReader.ReadFile(path).Select(e => e.Topic));
    }

    [Fact]
    public void Data_files_are_ordered_numerically()
    {
        using TempDir tmp = new TempDir();
        foreach (string name in new[] { "1000000.jsonl", "999999.jsonl", "000002.jsonl" })
        {
            File.WriteAllText(tmp.Combine(name), string.Empty);
        }

        Assert.Equal(["000002.jsonl", "999999.jsonl", "1000000.jsonl"], RecordingReader.GetDataFiles(tmp.Path).Select(Path.GetFileName));
    }

    [Theory]
    [InlineData("")]
    [InlineData("[]")]
    [InlineData("{\"subs\":1}")]
    public void Invalid_lines_throw(string line) =>
        Assert.ThrowsAny<System.Text.Json.JsonException>(() => RecordingReader.ParseLine(TestUtil.Utf8(line)));
}
