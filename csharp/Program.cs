using Google.Protobuf;
using Inteagle.Vdm.Mqtt;

var format = Environment.GetEnvironmentVariable("VDM_PAYLOAD_FORMAT") ?? "protobuf";
if (format is not ("protobuf" or "json") ||
    !int.TryParse(Environment.GetEnvironmentVariable("MQTT_PORT") ?? "1883", out var port))
{
    Console.Error.WriteLine("MQTT_PORT 必须是整数，VDM_PAYLOAD_FORMAT 支持 protobuf 或 json。");
    return 2;
}
var connection = new VdmConnection(
    Environment.GetEnvironmentVariable("MQTT_HOST") ?? "",
    Environment.GetEnvironmentVariable("VDM_DEVICE_ID") ?? "",
    port, format == "protobuf" ? VdmPayloadFormat.Protobuf : VdmPayloadFormat.Json,
    Environment.GetEnvironmentVariable("MQTT_USERNAME"), Environment.GetEnvironmentVariable("MQTT_PASSWORD"));

using var stop = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.Cancel(); };
try
{
    if (args.FirstOrDefault() == "--set-sample-frequency")
    {
        if (args.Length != 2 || !int.TryParse(args[1], out var hz))
            throw new ArgumentException("用法：--set-sample-frequency <1..60>");
        await VdmSettings.SetSampleFrequencyAsync(connection, hz, stop.Token);
        Console.WriteLine($"OK 设备已确认测量采样频率设置为 {hz} Hz");
        return 0;
    }

    await VdmReceiver.RunAsync(connection, PrintReport, stop.Token, args.Length == 0 ? null : args,
        onDecodeError: (topic, error) => Console.Error.WriteLine($"DECODE_ERROR {topic} {error.Message}"),
        onReady: topics => Console.WriteLine($"READY {string.Join(", ", topics)}"));
    return 0;
}
catch (OperationCanceledException) when (stop.IsCancellationRequested) { return 0; }
catch (ArgumentException ex) { Console.Error.WriteLine(ex.Message); return 2; }
catch (Exception ex) { Console.Error.WriteLine($"MQTT_ERROR {ex.Message}"); return 1; }

static Task PrintReport(VdmReport report)
{
    var data = report switch
    {
        VdmReport.Protobuf pb => JsonFormatter.Default.Format(pb.Value),
        VdmReport.Json json => json.Value.GetRawText(),
        _ => throw new InvalidOperationException()
    };
    Console.WriteLine($"{report.Topic} {data}");
    return Task.CompletedTask;
}
