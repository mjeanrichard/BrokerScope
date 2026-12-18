using System.Text;

namespace BrokerScope.Benchmarks;

internal static class TestData
{
    /// <summary>~1 KB JSON payload (typical telemetry document).</summary>
    public static byte[] JsonPayload(int size = 1024)
    {
        StringBuilder sb = new StringBuilder("{\"device\":\"sensor-0042\",\"ts\":1765966530123,\"values\":[");
        int i = 0;
        while (sb.Length < size - 40)
        {
            if (i > 0)
            {
                sb.Append(',');
            }

            sb.Append("{\"n\":\"ch").Append(i).Append("\",\"v\":").Append(20.5 + i).Append('}');
            i++;
        }

        sb.Append("],\"status\":\"ok\"}");
        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    public static byte[] TextPayload(int size = 1024) => Encoding.UTF8.GetBytes(new string('t', size));

    public static byte[] BinaryPayload(int size = 1024)
    {
        byte[] data = new byte[size];
        new Random(42).NextBytes(data);
        data[0] = 0xFF; // guarantees invalid UTF-8
        return data;
    }

    /// <summary>Topics like <c>site/3/line/17/machine/912/sensor/4</c>.</summary>
    public static string[] Topics(int count)
    {
        string[] topics = new string[count];
        for (int i = 0; i < count; i++)
        {
            topics[i] = $"site/{i % 10}/line/{i / 10 % 100}/machine/{i / 1000}/sensor/{i % 7}";
        }

        return topics;
    }
}
