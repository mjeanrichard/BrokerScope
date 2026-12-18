using BenchmarkDotNet.Running;
using BrokerScope.Benchmarks;

// Usage:
//   dotnet run -c Release -- throughput [messages]   end-to-end msg/s with and without recording
//   dotnet run -c Release -- footprint [topics]      memory per topic / window
//   dotnet run -c Release -- receive [messages]    MQTTnet client receive path over loopback TCP
//   dotnet run -c Release -- network host port [messages] [publishers]  real broker (e.g. Mosquitto in Docker)
//   dotnet run -c Release -- [BenchmarkDotNet args]  component micro-benchmarks (add --inProcess)
switch (args.FirstOrDefault())
{
    case "throughput":
        Throughput.Run(args.Length > 1 ? int.Parse(args[1], System.Globalization.CultureInfo.InvariantCulture) : 5_000_000);
        break;
    case "footprint":
        Footprint.Run(args.Length > 1 ? int.Parse(args[1], System.Globalization.CultureInfo.InvariantCulture) : 1_000_000);
        break;
    case "receive-raw":
        await Network.RunBlastAsync(args.Length > 1 ? int.Parse(args[1], System.Globalization.CultureInfo.InvariantCulture) : 1_000_000, rawClient: true);
        break;
    case "receive":
        await Network.RunBlastAsync(args.Length > 1 ? int.Parse(args[1], System.Globalization.CultureInfo.InvariantCulture) : 3_000_000);
        break;
    case "network":
        await Network.RunAsync(
            args[1],
            int.Parse(args[2], System.Globalization.CultureInfo.InvariantCulture),
            args.Length > 3 ? int.Parse(args[3], System.Globalization.CultureInfo.InvariantCulture) : 2_000_000,
            args.Length > 4 ? int.Parse(args[4], System.Globalization.CultureInfo.InvariantCulture) : 4);
        break;
    default:
        BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
        break;
}
