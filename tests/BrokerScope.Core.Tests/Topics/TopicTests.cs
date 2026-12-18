using BrokerScope.Core.Topics;

namespace BrokerScope.Core.Tests.Topics;

public class TopicFilterTests
{
    [Theory]
    [InlineData("a/b", true)]
    [InlineData("#", true)]
    [InlineData("a/#", true)]
    [InlineData("+", true)]
    [InlineData("a/+/b", true)]
    [InlineData("/", true)]
    [InlineData("a/#/b", false)]
    [InlineData("a#", false)]
    [InlineData("a+", false)]
    [InlineData("", false)]
    [InlineData("a\0b", false)]
    [InlineData("$share/g/a/#", true)]
    [InlineData("$share//a", false)]
    [InlineData("$share/g+/a", false)]
    [InlineData("$share/g#/a", false)]
    [InlineData("$share/g", false)]
    [InlineData("$share/g/", false)]
    public void Validates_filters(string filter, bool valid) =>
        Assert.Equal(valid, TopicFilter.IsValid(filter));

    [Theory]
    [InlineData("a/b", "a/b")]
    [InlineData("$share/g/a/b", "a/b")]
    [InlineData("$share/g", "")]
    public void Strips_shared_subscription_prefix(string filter, string expected) =>
        Assert.Equal(expected, TopicFilter.GetMatchPart(filter).ToString());

    [Theory]
    [InlineData("a/b", "a/b", true)]
    [InlineData("a/b", "a/c", false)]
    [InlineData("a/b", "a/b/c", false)]
    [InlineData("a/b/c", "a/b", false)]
    [InlineData("a/+", "a/b", true)]
    [InlineData("a/+", "a", false)]
    [InlineData("a/+", "a/", true)]
    [InlineData("a/+/c", "a/b/c", true)]
    [InlineData("+/+", "/x", true)]
    [InlineData("#", "a/b/c", true)]
    [InlineData("a/#", "a", true)]
    [InlineData("a/#", "a/b/c", true)]
    [InlineData("a/#", "b", false)]
    [InlineData("#", "$SYS/x", false)]
    [InlineData("+/x", "$SYS/x", false)]
    [InlineData("$SYS/#", "$SYS/x", true)]
    [InlineData("", "a", false)]
    [InlineData("a", "", false)]
    [InlineData("+", "", true)]
    public void Matches_topics(string filter, string topic, bool expected) =>
        Assert.Equal(expected, TopicFilter.Matches(filter, topic));

    [Fact]
    public void Matching_allocates_nothing()
    {
        long bytes = TestUtil.Allocated(() =>
        {
            for (int i = 0; i < 100; i++)
            {
                TopicFilter.Matches("plant/+/line/#", "plant/a/line/b/c");
            }
        });
        Assert.Equal(0, bytes);
    }
}

public class SubscriptionSetTests
{
    [Fact]
    public void Empty_has_version_zero_and_matches_nothing()
    {
        Assert.Equal(0, SubscriptionSet.Empty.Version);
        Assert.Equal(0UL, SubscriptionSet.Empty.Match("a"));
    }

    [Fact]
    public void Keeps_slots_for_existing_filters()
    {
        SubscriptionSet s1 = SubscriptionSet.Empty.With(["a/#", "b/#", "c/#", "a/#"]);
        Assert.Equal(["a/#", "b/#", "c/#"], s1.Slots);

        SubscriptionSet s2 = s1.With(["c/#", "d/#"]);
        Assert.Equal(["d/#", null, "c/#"], s2.Slots);
        Assert.NotEqual(s1.Version, s2.Version);

        Assert.Equal(0b100UL, s2.Match("c/x"));
        Assert.Equal(0b001UL, s2.Match("d"));
        Assert.Equal(0UL, s2.Match("b/x"));

        SubscriptionSet s3 = s2.With([]);
        Assert.Empty(s3.Slots);
    }

    [Fact]
    public void Overlapping_filters_set_multiple_bits()
    {
        SubscriptionSet set = SubscriptionSet.Empty.With(["plant/#", "plant/+/temp", "other"]);
        Assert.Equal(0b011UL, set.Match("plant/l1/temp"));
    }

    [Fact]
    public void Validates_input()
    {
        Assert.Throws<ArgumentNullException>(() => SubscriptionSet.Empty.With(null!));
        Assert.Throws<ArgumentException>(() => SubscriptionSet.Empty.With(["a#"]));
        IEnumerable<string> tooMany = Enumerable.Range(0, SubscriptionSet.MaxSubscriptions + 1).Select(i => $"t{i}");
        Assert.Throws<ArgumentException>(() => SubscriptionSet.Empty.With(tooMany));
        IEnumerable<string> max = Enumerable.Range(0, SubscriptionSet.MaxSubscriptions).Select(i => $"t{i}");
        SubscriptionSet full = SubscriptionSet.Empty.With(max);
        Assert.Equal(1UL << 63, full.Match("t63"));
    }
}
