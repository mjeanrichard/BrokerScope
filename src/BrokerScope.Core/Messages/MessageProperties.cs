using System.Buffers;
using System.Buffers.Binary;
using System.Text;

namespace BrokerScope.Core.Messages;

/// <summary>MQTT 5 publish property kinds stored in a property blob.</summary>
public enum MessagePropertyKind : byte
{
    None = 0,
    ContentType = 1,
    ResponseTopic = 2,
    CorrelationData = 3,
    MessageExpiryInterval = 4,
    PayloadFormatIndicator = 5,
    UserProperty = 6,
    SubscriptionIdentifier = 7,
}

/// <summary>
/// Writes MQTT 5 publish properties into a compact blob so a message needs no
/// per-property objects. Layout per entry: kind (1 byte), value length
/// (7-bit varint), value bytes. A user property value is: name length (varint),
/// name, value. Integers are little-endian uint32 (indicator: 1 byte).
/// </summary>
public ref struct MessagePropertyWriter(IBufferWriter<byte> output)
{
    private readonly IBufferWriter<byte> _output = output;

    public void WriteString(MessagePropertyKind kind, string? value)
    {
        if (value is null)
        {
            return;
        }

        int length = Encoding.UTF8.GetByteCount(value);
        Span<byte> span = Begin(kind, length);
        Encoding.UTF8.GetBytes(value, span);
        _output.Advance(length);
    }

    public void WriteBytes(MessagePropertyKind kind, ReadOnlySpan<byte> value)
    {
        value.CopyTo(Begin(kind, value.Length));
        _output.Advance(value.Length);
    }

    public void WriteUInt32(MessagePropertyKind kind, uint value)
    {
        BinaryPrimitives.WriteUInt32LittleEndian(Begin(kind, 4), value);
        _output.Advance(4);
    }

    public void WriteByte(MessagePropertyKind kind, byte value)
    {
        Begin(kind, 1)[0] = value;
        _output.Advance(1);
    }

    public void WriteUserProperty(string name, string value)
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(value);
        int valueLength = Encoding.UTF8.GetByteCount(value);
        Span<byte> span = BeginUserProperty(name, valueLength, out int total);
        Encoding.UTF8.GetBytes(value, span);
        _output.Advance(total);
    }

    /// <summary>Writes a user property whose value is already UTF-8 encoded.</summary>
    public void WriteUserProperty(string name, ReadOnlySpan<byte> utf8Value)
    {
        ArgumentNullException.ThrowIfNull(name);
        Span<byte> span = BeginUserProperty(name, utf8Value.Length, out int total);
        utf8Value.CopyTo(span);
        _output.Advance(total);
    }

    /// <summary>Writes header and name; returns the span for the value bytes.</summary>
    private readonly Span<byte> BeginUserProperty(string name, int valueLength, out int total)
    {
        int nameLength = Encoding.UTF8.GetByteCount(name);
        total = VarIntSize(nameLength) + nameLength + valueLength;
        Span<byte> span = Begin(MessagePropertyKind.UserProperty, total);
        int pos = WriteVarInt(span, nameLength);
        pos += Encoding.UTF8.GetBytes(name, span[pos..]);
        return span.Slice(pos, valueLength);
    }

    private readonly Span<byte> Begin(MessagePropertyKind kind, int length)
    {
        int header = 1 + VarIntSize(length);
        Span<byte> span = _output.GetSpan(header + length);
        span[0] = (byte)kind;
        WriteVarInt(span[1..], length);
        _output.Advance(header);
        return _output.GetSpan(length);
    }

    internal static int VarIntSize(int value)
    {
        int size = 1;
        while ((uint)value >= 0x80)
        {
            value = (int)((uint)value >> 7);
            size++;
        }

        return size;
    }

    private static int WriteVarInt(Span<byte> span, int value)
    {
        int pos = 0;
        uint v = (uint)value;
        while (v >= 0x80)
        {
            span[pos++] = (byte)(v | 0x80);
            v >>= 7;
        }

        span[pos++] = (byte)v;
        return pos;
    }
}

/// <summary>Enumerates a property blob written by <see cref="MessagePropertyWriter"/>.</summary>
public ref struct MessagePropertyReader(ReadOnlySpan<byte> blob)
{
    private readonly ReadOnlySpan<byte> _blob = blob;
    private int _pos;

    public MessagePropertyKind Kind { get; private set; }

    /// <summary>Raw value; for user properties the value part only.</summary>
    public ReadOnlySpan<byte> Value { get; private set; }

    /// <summary>User property name (UTF-8); empty for other kinds.</summary>
    public ReadOnlySpan<byte> Name { get; private set; }

    public readonly uint UInt32Value => Value.Length == 1 ? Value[0] : BinaryPrimitives.ReadUInt32LittleEndian(Value);

    public bool MoveNext()
    {
        if (_pos >= _blob.Length)
        {
            Kind = MessagePropertyKind.None;
            return false;
        }

        Kind = (MessagePropertyKind)_blob[_pos++];
        int length = ReadVarInt(_blob, ref _pos);
        ReadOnlySpan<byte> value = _blob.Slice(_pos, length);
        _pos += length;

        if (Kind == MessagePropertyKind.UserProperty)
        {
            int p = 0;
            int nameLength = ReadVarInt(value, ref p);
            Name = value.Slice(p, nameLength);
            Value = value[(p + nameLength)..];
        }
        else
        {
            Name = default;
            Value = value;
        }

        return true;
    }

    private static int ReadVarInt(ReadOnlySpan<byte> span, ref int pos)
    {
        int result = 0;
        int shift = 0;
        byte b;
        do
        {
            b = span[pos++];
            result |= (b & 0x7F) << shift;
            shift += 7;
        }
        while ((b & 0x80) != 0);

        return result;
    }
}
