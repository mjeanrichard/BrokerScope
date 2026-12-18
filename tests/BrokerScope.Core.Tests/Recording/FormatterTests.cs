using System.Text;
using System.Text.Json;
using BrokerScope.Core.Memory;
using BrokerScope.Core.Messages;
using BrokerScope.Core.Recording;
using BrokerScope.Core.Topics;

namespace BrokerScope.Core.Tests.Recording;

public class JsonlFormatterTests
{
    private static string Format(byte[] payload, byte[]? props = null, ulong mask = 0, SubscriptionSet? subs = null, bool includeSubs = true, string topic = "a/b")
    {
        using JsonlFormatter formatter = new JsonlFormatter();
        ReadOnlySpan<byte> line = formatter.Format(TestUtil.Message(topic, payload, properties: props, mask: mask, subscriptions: subs), includeSubs);
        Assert.Equal((byte)'\n', line[^1]);
        Assert.Equal(-1, line[..^1].IndexOf((byte)'\n'));
        return Encoding.UTF8.GetString(line[..^1]);
    }

    [Fact]
    public void Writes_text_payload_and_metadata()
    {
        string line = Format(TestUtil.Utf8("21.5 °C \"quoted\" <tag>"));
        Assert.Equal(
            """{"t":"2026-12-17T10:15:30.1234567Z","c":"conn","topic":"a/b","qos":1,"retain":false,"enc":"utf8","payload":"21.5 °C \"quoted\" <tag>"}""",
            line);
    }

    [Fact]
    public void Embeds_json_payload_byte_exact()
    {
        string line = Format(TestUtil.Utf8("""{"a": [1, 2]}"""));
        Assert.EndsWith("""
            "enc":"json","payload":{"a": [1, 2]}}
            """, line);
    }

    [Theory]
    [InlineData("{\"a\":\n1}")]
    [InlineData(" {\"a\":1}")]
    [InlineData("{\"a\":1} ")]
    public void Json_with_newlines_or_outer_whitespace_is_stored_as_string(string payload)
    {
        string line = Format(TestUtil.Utf8(payload));
        Assert.Contains("\"enc\":\"utf8\"", line, StringComparison.Ordinal);
        using JsonDocument doc = JsonDocument.Parse(line);
        Assert.Equal(payload, doc.RootElement.GetProperty("payload").GetString());
    }

    [Fact]
    public void Binary_payload_is_base64()
    {
        string line = Format([0xFF, 0x00, 0x01]);
        Assert.Contains("\"enc\":\"base64\",\"payload\":\"/wAB\"", line, StringComparison.Ordinal);
    }

    [Fact]
    public void Writes_properties_grouped()
    {
        ReusableBufferWriter buffer = new ReusableBufferWriter();
        MessagePropertyWriter w = new MessagePropertyWriter(buffer);
        w.WriteUserProperty("k1", "v1");
        w.WriteString(MessagePropertyKind.ContentType, "text/plain");
        w.WriteString(MessagePropertyKind.ResponseTopic, "r");
        w.WriteBytes(MessagePropertyKind.CorrelationData, [1, 2]);
        w.WriteUInt32(MessagePropertyKind.MessageExpiryInterval, 60);
        w.WriteByte(MessagePropertyKind.PayloadFormatIndicator, 1);
        w.WriteUInt32(MessagePropertyKind.SubscriptionIdentifier, 5);
        w.WriteUserProperty("k2", "v2");
        w.WriteBytes((MessagePropertyKind)99, [0]); // unknown kind is ignored

        string line = Format("x"u8.ToArray(), buffer.WrittenSpan.ToArray());
        Assert.EndsWith(
            """
            "props":{"contentType":"text/plain","responseTopic":"r","correlationData":"AQI=","messageExpiryInterval":60,"payloadFormatIndicator":1,"userProperties":[["k1","v1"],["k2","v2"]],"subscriptionIdentifiers":[5]}}
            """,
            line);
    }

    [Fact]
    public void Properties_without_user_or_subscription_ids()
    {
        ReusableBufferWriter buffer = new ReusableBufferWriter();
        new MessagePropertyWriter(buffer).WriteString(MessagePropertyKind.ContentType, "c");
        string line = Format("x"u8.ToArray(), buffer.WrittenSpan.ToArray());
        Assert.EndsWith("\"props\":{\"contentType\":\"c\"}}", line, StringComparison.Ordinal);
    }

    [Fact]
    public void Lists_matched_subscriptions_when_requested()
    {
        SubscriptionSet subs = SubscriptionSet.Empty.With(["a/#", "x", "a/+"]);
        ulong mask = subs.Match("a/b");
        Assert.EndsWith("\"subs\":[\"a/#\",\"a/+\"]}", Format("1"u8.ToArray(), mask: mask, subs: subs), StringComparison.Ordinal);
        Assert.DoesNotContain("subs", Format("1"u8.ToArray(), mask: mask, subs: subs, includeSubs: false), StringComparison.Ordinal);
        Assert.DoesNotContain("subs", Format("1"u8.ToArray(), mask: 0, subs: subs), StringComparison.Ordinal);
    }

    [Fact]
    public void Formatting_allocates_nothing()
    {
        using JsonlFormatter formatter = new JsonlFormatter();
        SubscriptionSet subs = SubscriptionSet.Empty.With(["plant/#"]);
        byte[] json = TestUtil.Utf8("""{"temperature":21.5,"unit":"C"}""");
        byte[] text = TestUtil.Utf8("plain text value");
        byte[] binary = new byte[] { 0xFF, 1, 2, 3 };
        ReusableBufferWriter buffer = new ReusableBufferWriter();
        MessagePropertyWriter w = new MessagePropertyWriter(buffer);
        w.WriteString(MessagePropertyKind.ContentType, "application/json");
        w.WriteUserProperty("k", "v");
        byte[] props = buffer.WrittenSpan.ToArray();
        long bytes = TestUtil.Allocated(() =>
        {
            for (int i = 0; i < 100; i++)
            {
                formatter.Format(TestUtil.Message("plant/line1/temp", json, properties: props, mask: 1, subscriptions: subs), true);
                formatter.Format(TestUtil.Message("plant/line1/temp", text), false);
                formatter.Format(TestUtil.Message("plant/line1/temp", binary), false);
            }
        });
        Assert.Equal(0, bytes);
    }
}

public class FolderNameTests
{
    [Theory]
    [InlineData("plant/#", "plant%2F%23")]
    [InlineData("a/+/b", "a%2F%2B%2Fb")]
    [InlineData("$share/g/x", "%24share%2Fg%2Fx")]
    [InlineData("50%", "50%25")]
    [InlineData("a:b*c?\"<>|\\~", "a%3Ab%2Ac%3F%22%3C%3E%7C%5C%7E")]
    [InlineData("con", "%63on")]
    [InlineData("COM1.txt", "%43OM1.txt")]
    [InlineData("console", "console")]
    [InlineData("a.b", "a.b")]
    [InlineData("end.", "end%2E")]
    [InlineData("end ", "end%20")]
    [InlineData(" start", "%20start")]
    [InlineData("tab\t", "tab%09")]
    [InlineData("ü", "ü")]
    [InlineData("😀", "%F0%9F%98%80")]
    [InlineData("", "%")]
    public void Encodes_safely(string value, string expected) =>
        Assert.Equal(expected, FolderName.Encode(value));

    [Fact]
    public void Lone_surrogate_is_encoded_as_replacement() =>
        Assert.Equal("%EF%BF%BDx", FolderName.Encode("\ud800x"));

    [Fact]
    public void Long_names_are_truncated_with_hash()
    {
        string a = FolderName.Encode(new string('a', 300));
        string b = FolderName.Encode(new string('a', 299) + "b");
        Assert.Equal(FolderName.MaxLength, a.Length);
        Assert.Contains('~', a);
        Assert.NotEqual(a, b);
        Assert.Equal(new string('a', FolderName.MaxLength), FolderName.Encode(new string('a', FolderName.MaxLength)));
    }

    [Fact]
    public void Long_names_are_limited_by_utf8_bytes_and_keep_escapes_whole()
    {
        string wide = FolderName.Encode(new string('\u00e9', 200)); // 2 UTF-8 bytes each
        Assert.InRange(Encoding.UTF8.GetByteCount(wide), FolderName.MaxLength - 1, FolderName.MaxLength);

        string escaped = FolderName.Encode(new string('/', 100));
        string stem = escaped[..escaped.IndexOf('~', StringComparison.Ordinal)];
        Assert.Equal(0, stem.Length % 3);
        Assert.StartsWith("%2F", stem, StringComparison.Ordinal);
        Assert.True(escaped.Length <= FolderName.MaxLength);
    }

    [Fact]
    public void Recording_folder_name()
    {
        Assert.Equal("2026-12-17_101530_my%2Fbroker", FolderName.ForRecording(new DateTime(2026, 12, 17, 10, 15, 30, DateTimeKind.Utc), "my/broker"));
        Assert.Throws<ArgumentNullException>(() => FolderName.Encode(null!));
    }
}
