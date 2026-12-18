using BrokerScope.Core.Tree;

namespace BrokerScope.Core.Tests.Tree;

public class TopicTreeTests
{
    [Theory]
    [InlineData(-1)]
    [InlineData(3)]
    [InlineData(2048)]
    public void Preview_size_must_be_power_of_two(int size) =>
        Assert.Throws<ArgumentOutOfRangeException>(() => new TopicTree(size));

    [Fact]
    public void Creates_levels_and_reuses_ancestors()
    {
        var tree = new TopicTree();
        var conn = tree.AddConnection("broker");
        var root = tree.GetRoot(conn);
        Assert.Equal(1, tree.ConnectionCount);
        Assert.Equal("broker", tree.GetName(root).ToString());

        var abc = tree.GetOrAddTopic(conn, "a/b/c");
        Assert.Equal(4, tree.NodeCount);
        var abd = tree.GetOrAddTopic(conn, "a/b/d");
        Assert.Equal(5, tree.NodeCount);
        var x = tree.GetOrAddTopic(conn, "x");
        Assert.Equal(6, tree.NodeCount);
        Assert.Equal(abc, tree.GetOrAddTopic(conn, "a/b/c"));

        var ab = tree.GetParent(abc);
        Assert.Equal(ab, tree.GetParent(abd));
        Assert.Equal("a/b", tree.GetPath(ab));
        Assert.Equal("b", tree.GetName(ab).ToString());
        Assert.Equal("x", tree.GetName(x).ToString());
        Assert.Equal(2, tree.GetChildCount(ab));
        Assert.Equal(abd, tree.GetFirstChild(ab));
        Assert.Equal(abc, tree.GetNextSibling(abd));
        Assert.Equal(TopicTree.None, tree.GetNextSibling(abc));
        Assert.Equal(conn, tree.GetConnectionIndex(abc));
        Assert.Equal(TopicTree.None, tree.GetParent(root));

        Assert.Equal(ab, tree.Find(conn, "a/b"));
        Assert.Equal("a/b/c", tree.GetPath(abc));
        Assert.Equal("a/b/c", tree.GetPathSpan(abc).ToString());
        Assert.Equal(TopicTree.None, tree.Find(conn, "nope"));
        Assert.Throws<ArgumentNullException>(() => tree.GetOrAddTopic(conn, null!));
        Assert.Throws<ArgumentNullException>(() => tree.AddConnection(null!));
    }

    [Fact]
    public void Handles_empty_levels()
    {
        var tree = new TopicTree();
        var conn = tree.AddConnection("c");
        var id = tree.GetOrAddTopic(conn, "/a//b");
        Assert.Equal("b", tree.GetName(id).ToString());
        var empty = tree.Find(conn, "");
        Assert.NotEqual(TopicTree.None, empty);
        Assert.Equal(string.Empty, tree.GetName(empty).ToString());
        Assert.Equal(5, tree.NodeCount); // root, "", "/a", "/a/", "/a//b"
    }

    [Fact]
    public void Index_grows_and_keeps_all_topics_findable()
    {
        var tree = new TopicTree();
        var c1 = tree.AddConnection("one");
        var c2 = tree.AddConnection("two");
        var ids = new Dictionary<string, int>();
        for (var i = 0; i < 5000; i++)
        {
            var topic = $"dev/{i % 37}/sensor{i}";
            ids[topic] = tree.GetOrAddTopic(i % 2 == 0 ? c1 : c2, topic);
        }

        foreach (var (topic, id) in ids)
        {
            Assert.Equal(id, tree.GetOrAddTopic(tree.GetConnectionIndex(id), topic));
            Assert.Equal(topic, tree.GetPath(id));
        }

        Assert.Equal(TopicTree.None, tree.Find(c1, "dev/1/sensor1")); // belongs to c2
    }

    [Fact]
    public void Connections_are_separate()
    {
        var tree = new TopicTree();
        var c1 = tree.AddConnection("one");
        var c2 = tree.AddConnection("two");
        var t1 = tree.GetOrAddTopic(c1, "a");
        var t2 = tree.GetOrAddTopic(c2, "a");
        Assert.NotEqual(t1, t2);
        Assert.Equal(tree.GetRoot(c2), tree.GetParent(t2));
    }

    [Fact]
    public void Records_counts_timestamps_and_previews()
    {
        var tree = new TopicTree(previewBytes: 4);
        var conn = tree.AddConnection("c");
        var leaf = tree.GetOrAddTopic(conn, "a/b");
        var mid = tree.GetParent(leaf);
        var root = tree.GetRoot(conn);

        tree.RecordMessage(leaf, 100, "hello"u8);
        tree.RecordMessage(mid, 200, "x"u8);
        tree.RecordMessage(leaf, 300, "hi"u8);

        Assert.Equal(2, tree.TopicCount);
        Assert.Equal(2, tree.GetOwnCount(leaf));
        Assert.Equal(1, tree.GetOwnCount(mid));
        Assert.Equal(3, tree.GetSubtreeCount(mid));
        Assert.Equal(3, tree.GetSubtreeCount(root));
        Assert.Equal(0, tree.GetOwnCount(root));
        Assert.Equal(300, tree.GetLastTicks(leaf));
        Assert.Equal(200, tree.GetLastTicks(mid));
        Assert.Equal(300, tree.GetSubtreeLastTicks(mid));
        Assert.Equal(2, tree.GetLastPayloadLength(leaf));
        Assert.Equal("hi"u8.ToArray(), tree.GetPreview(leaf).ToArray());

        tree.RecordMessage(leaf, 400, "longer"u8);
        Assert.Equal("long"u8.ToArray(), tree.GetPreview(leaf).ToArray());
        Assert.Equal(6, tree.GetLastPayloadLength(leaf));
    }

    [Fact]
    public void Previews_can_be_disabled()
    {
        var tree = new TopicTree(previewBytes: 0);
        var conn = tree.AddConnection("c");
        var leaf = tree.GetOrAddTopic(conn, "a");
        tree.RecordMessage(leaf, 1, "payload"u8);
        Assert.True(tree.GetPreview(leaf).IsEmpty);
    }

    [Fact]
    public void Drains_changed_nodes_once()
    {
        var tree = new TopicTree();
        var conn = tree.AddConnection("c");
        var leaf = tree.GetOrAddTopic(conn, "a/b");
        tree.RecordMessage(leaf, 1, []);
        tree.RecordMessage(leaf, 2, []);
        Assert.Equal(3, tree.PendingChangeCount);

        var changes = new List<int>();
        tree.DrainChanges(changes);
        Assert.Equal(3, changes.Count);
        Assert.Contains(leaf, changes);
        Assert.Equal(0, tree.PendingChangeCount);

        tree.RecordMessage(leaf, 3, []);
        Assert.Equal(3, tree.PendingChangeCount);
        Assert.Throws<ArgumentNullException>(() => tree.DrainChanges(null!));
    }

    [Fact]
    public void Caches_subscription_masks_per_version()
    {
        var tree = new TopicTree();
        var conn = tree.AddConnection("c");
        var leaf = tree.GetOrAddTopic(conn, "a");
        Assert.True(tree.TryGetSubscriptionMask(leaf, 0, out var mask));
        Assert.Equal(0UL, mask);
        Assert.False(tree.TryGetSubscriptionMask(leaf, 5, out _));
        tree.SetSubscriptionMask(leaf, 5, 0b101);
        Assert.True(tree.TryGetSubscriptionMask(leaf, 5, out mask));
        Assert.Equal(0b101UL, mask);
    }

    [Fact]
    public void Recording_on_existing_topics_allocates_nothing()
    {
        var tree = new TopicTree();
        var conn = tree.AddConnection("c");
        var topic = "plant/line1/machine7/temperature";
        tree.GetOrAddTopic(conn, topic);
        var payload = new byte[200];
        var changes = new List<int>(16);
        var bytes = TestUtil.Allocated(() =>
        {
            for (var i = 0; i < 100; i++)
            {
                var id = tree.GetOrAddTopic(conn, topic);
                tree.RecordMessage(id, i, payload);
            }

            tree.DrainChanges(changes);
            changes.Clear();
        });
        Assert.Equal(0, bytes);
    }
}
