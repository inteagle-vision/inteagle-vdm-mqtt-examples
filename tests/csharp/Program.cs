using System.Diagnostics;
using System.Net;
using System.Text;
using System.Text.Json;
using Google.Protobuf;
using Inteagle.Vdm.Mqtt.V1;
using MQTTnet;
using MQTTnet.Server;

const string topic = "vdm/SMOKE/telemetry";
const int port = 18883;
var factory = new MqttFactory();
var options = factory.CreateServerOptionsBuilder().WithDefaultEndpoint()
    .WithDefaultEndpointBoundIPAddress(IPAddress.Loopback)
    .WithDefaultEndpointBoundIPV6Address(IPAddress.IPv6Loopback)
    .WithDefaultEndpointPort(port).Build();
using var broker = factory.CreateMqttServer(options);
await broker.StartAsync();
try
{
    await MultiDeviceSmoke.RunAsync(broker, port, wildcard: false);
    await MultiDeviceSmoke.RunAsync(broker, port, wildcard: true);
    var requestedHz = 10;
    broker.InterceptingPublishAsync += async e =>
    {
        if (e.ApplicationMessage.Topic != "vdm/SMOKE/rpc/req") return;
        var packet = e.ApplicationMessage.PayloadSegment;
        byte[] response;
        if (packet[0] == '{')
        {
            using var doc = JsonDocument.Parse(packet.AsMemory());
            var request = doc.RootElement;
            var ok = request.GetProperty("method").GetString() == "setAttr" &&
                request.GetProperty("params").GetProperty("sampleFreq").GetInt32() == requestedHz;
            response = JsonSerializer.SerializeToUtf8Bytes(new { reqId = request.GetProperty("reqId").GetInt32(), code = ok ? 0 : 3 });
        }
        else
        {
            var request = RpcRequest.Parser.ParseFrom(packet.AsSpan());
            var ok = request.SchemaVersion == 1 && request.SetAttr?.SampleFrequencyHz == requestedHz;
            response = new RpcResponse { SchemaVersion = 1, ReqId = request.ReqId, Code = ok ? 0 : 3, SetAttr = new Empty() }.ToByteArray();
        }
        var message = new MqttApplicationMessageBuilder().WithTopic("vdm/SMOKE/rpc/resp").WithPayload(response).Build();
        await broker.InjectApplicationMessage(new InjectedMqttApplicationMessage(message));
    };
    foreach (var format in new[] { "protobuf", "json" })
    {
        var start = new ProcessStartInfo(args.Length == 1 ? args[0] : "dotnet") { RedirectStandardOutput = true, UseShellExecute = false };
        if (args.Length == 0) start.ArgumentList.Add(Path.Combine(AppContext.BaseDirectory, "Inteagle.Vdm.Mqtt.Cli.dll"));
        start.Environment["MQTT_HOST"] = "127.0.0.1";
        start.Environment["MQTT_PORT"] = port.ToString();
        start.Environment["VDM_DEVICE_ID"] = "SMOKE";
        if (format == "protobuf") start.Environment.Remove("VDM_PAYLOAD_FORMAT");
        else start.Environment["VDM_PAYLOAD_FORMAT"] = format;
        var settings = new ProcessStartInfo(start.FileName) { RedirectStandardOutput = true, UseShellExecute = false };
        foreach (var arg in start.ArgumentList) settings.ArgumentList.Add(arg);
        foreach (var (key, value) in start.Environment) settings.Environment[key] = value;
        settings.ArgumentList.Add("--set-sample-frequency");
        settings.ArgumentList.Add(requestedHz.ToString());
        using (var setter = Process.Start(settings) ?? throw new InvalidOperationException("Setter failed to start"))
        {
            await setter.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(45));
            var output = await setter.StandardOutput.ReadToEndAsync();
            if (setter.ExitCode != 0 || !output.Contains("10 Hz")) throw new InvalidDataException(output);
            Console.WriteLine($"PASS {format} setAttr sampleFreq=10");
        }
        using var receiver = Process.Start(start) ?? throw new InvalidOperationException("Receiver failed to start");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        try
        {
            if (await receiver.StandardOutput.ReadLineAsync(timeout.Token) != $"READY {topic}")
                throw new InvalidDataException("Receiver did not subscribe to telemetry");
            var telemetry = new Telemetry { SchemaVersion = 1, Displacement = new DisplacementTelemetry() };
            telemetry.Displacement.Targets.Add(new TargetDisplacementSeries { TargetId = "T1", Dx = { 0.25f }, Dy = { -0.5f } });
            var payload = format == "protobuf" ? telemetry.ToByteArray() :
                Encoding.UTF8.GetBytes("""{"disp":{"d":{"T1":{"dx":[0.25],"dy":[-0.5]}}}}""");
            var message = new MqttApplicationMessageBuilder().WithTopic(topic).WithPayload(payload).Build();
            await broker.InjectApplicationMessage(new InjectedMqttApplicationMessage(message));
            var line = await receiver.StandardOutput.ReadLineAsync(timeout.Token);
            if (line == null || !line.StartsWith(topic + " ", StringComparison.Ordinal))
                throw new InvalidDataException($"Missing telemetry output: {line}");
            using var document = JsonDocument.Parse(line[(topic.Length + 1)..]);
            var target = format == "json" ? document.RootElement.GetProperty("disp").GetProperty("d").GetProperty("T1")
                : document.RootElement.GetProperty("displacement").GetProperty("targets")[0];
            if ((format == "protobuf" && target.GetProperty("targetId").GetString() != "T1") ||
                target.GetProperty("dx")[0].GetDouble() != 0.25 || target.GetProperty("dy")[0].GetDouble() != -0.5)
                throw new InvalidDataException(line);
            Console.WriteLine($"PASS {format} {line}");
        }
        finally
        {
            if (!receiver.HasExited) receiver.Kill();
            await receiver.WaitForExitAsync();
        }
    }
}
finally
{
    await broker.StopAsync();
}
