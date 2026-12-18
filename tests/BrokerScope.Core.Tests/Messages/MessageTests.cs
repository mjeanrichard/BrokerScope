using System.Text;
using BrokerScope.Core.Memory;
using BrokerScope.Core.Messages;

namespace BrokerScope.Core.Tests.Messages;

public class MessagePropertyTests
{
    [Fact]
    public void Round_trips_all_kinds()
    {
        ReusableBufferWriter buffer = new ReusableBufferWriter();
        MessagePropertyWriter w = new MessagePropertyWriter(buffer);
        w.WriteString(MessagePropertyKind.ContentType, "application/json");
        w.WriteString(MessagePropertyKind.ResponseTopic, null); // skipped
        w.WriteString(MessagePropertyKind.ResponseTopic, "reply/to");
        w.WriteBytes(MessagePropertyKind.CorrelationData, [1, 2, 3]);
        w.WriteUInt32(MessagePropertyKind.MessageExpiryInterval, 3600);
        w.WriteByte(MessagePropertyKind.PayloadFormatIndicator, 1);
        w.WriteUserProperty("k", "välue");
        w.WriteUserProperty("k2", "v2"u8);
        w.WriteUInt32(MessagePropertyKind.SubscriptionIdentifier, 7);

        MessagePropertyReader r = new MessagePropertyReader(buffer.WrittenSpan);
        Assert.True(r.MoveNext());
        Assert.Equal(MessagePropertyKind.ContentType, r.Kind);
        Assert.Equal("application/json", Encoding.UTF8.GetString(r.Value));
        Assert.True(r.Name.IsEmpty);
        Assert.True(r.MoveNext());
        Assert.Equal("reply/to", Encoding.UTF8.GetString(r.Value));
        Assert.True(r.MoveNext());
        Assert.Equal(new byte[] { 1, 2, 3 }, r.Value.ToArray());
        Assert.True(r.MoveNext());
        Assert.Equal(3600u, r.UInt32Value);
        Assert.True(r.MoveNext());
        Assert.Equal(1u, r.UInt32Value);
        Assert.True(r.MoveNext());
        Assert.Equal(MessagePropertyKind.UserProperty, r.Kind);
        Assert.Equal("k", Encoding.UTF8.GetString(r.Name));
        Assert.Equal("välue", Encoding.UTF8.GetString(r.Value));
        Assert.True(r.MoveNext());
        Assert.Equal("k2", Encoding.UTF8.GetString(r.Name));
        Assert.Equal("v2", Encoding.UTF8.GetString(r.Value));
        Assert.True(r.MoveNext());
        Assert.Equal(MessagePropertyKind.SubscriptionIdentifier, r.Kind);
        Assert.Equal(7u, r.UInt32Value);
        Assert.False(r.MoveNext());
        Assert.Equal(MessagePropertyKind.None, r.Kind);
    }

    [Theory]
    [InlineData(10)]
    [InlineData(200)]
    [InlineData(20_000)]
    public void Handles_multi_byte_lengths(int length)
    {
        string value = new string('x', length);
        ReusableBufferWriter buffer = new ReusableBufferWriter();
        MessagePropertyWriter w = new MessagePropertyWriter(buffer);
        w.WriteString(MessagePropertyKind.ContentType, value);
        w.WriteUserProperty(value, value);
        MessagePropertyReader r = new MessagePropertyReader(buffer.WrittenSpan);
        Assert.True(r.MoveNext());
        Assert.Equal(length, r.Value.Length);
        Assert.True(r.MoveNext());
        Assert.Equal(length, r.Name.Length);
        Assert.Equal(length, r.Value.Length);
        Assert.Equal(MessagePropertyWriter.VarIntSize(length), length < 128 ? 1 : length < 16384 ? 2 : 3);
    }

    [Fact]
    public void User_property_arguments_are_validated()
    {
        ReusableBufferWriter buffer = new ReusableBufferWriter();
        Assert.Throws<ArgumentNullException>(() => new MessagePropertyWriter(buffer).WriteUserProperty(null!, "v"));
        Assert.Throws<ArgumentNullException>(() => new MessagePropertyWriter(buffer).WriteUserProperty("k", (string)null!));
        Assert.Throws<ArgumentNullException>(() => new MessagePropertyWriter(buffer).WriteUserProperty(null!, "v"u8));
    }
}

public class PayloadClassifierTests
{
    [Theory]
    [InlineData("", PayloadKind.Text)]
    [InlineData("21.5", PayloadKind.Text)]
    [InlineData("hello world", PayloadKind.Text)]
    [InlineData("{\"a\":1}", PayloadKind.Json)]
    [InlineData("  [1,2,3]\n", PayloadKind.Json)]
    [InlineData("{abc}", PayloadKind.Text)]
    [InlineData("[1,2", PayloadKind.Text)]
    [InlineData("{", PayloadKind.Text)]
    [InlineData("{]", PayloadKind.Text)]
    [InlineData("[}", PayloadKind.Text)]
    [InlineData("{} {}", PayloadKind.Text)]
    [InlineData("123", PayloadKind.Text)]
    public void Classifies_text(string payload, PayloadKind expected) =>
        Assert.Equal(expected, PayloadClassifier.Classify(Encoding.UTF8.GetBytes(payload)));

    [Fact]
    public void Invalid_utf8_is_binary() =>
        Assert.Equal(PayloadKind.Binary, PayloadClassifier.Classify([0xFF, 0x00, 0x10]));

    [Fact]
    public void Classifying_valid_payloads_allocates_nothing()
    {
        byte[] json = "{\"temperature\":21.5,\"unit\":\"C\",\"tags\":[1,2,3]}"u8.ToArray();
        byte[] text = "some plain text payload"u8.ToArray();
        long bytes = TestUtil.Allocated(() =>
        {
            PayloadClassifier.Classify(json);
            PayloadClassifier.Classify(text);
            PayloadClassifier.Classify([0xFF]);
        });
        Assert.Equal(0, bytes);
    }
}
