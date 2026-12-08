using System.Text.Json;
using Google.Protobuf;
using Inteagle.Vdm.Mqtt.V1;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Protocol;

var host = Environment.GetEnvironmentVariable("MQTT_HOST");
var device = Environment.GetEnvironmentVariable("VDM_DEVICE_ID");
var format = Environment.GetEnvironmentVariable("VDM_PAYLOAD_FORMAT") ?? "protobuf";
var portText = Environment.GetEnvironmentVariable("MQTT_PORT") ?? "1883";
if (string.IsNullOrWhiteSpace(host) || string.IsNullOrWhiteSpace(device) ||
    device.IndexOfAny(['/', '#', '+', '\0']) >= 0 ||
    !int.TryParse(portText, out int port) || port is < 1 or > 65535 ||
    format is not ("protobuf" or "json"))
{
    Console.Error.WriteLine("请设置 MQTT_HOST 和单个 VDM_DEVICE_ID。MQTT_PORT 范围为 1..65535，VDM_PAYLOAD_FORMAT 支持 protobuf 或 json。");
    return 2;
}

if (args.Any(topic => topic is not ("telemetry" or "attributes" or "event" or "3A")))
{
    Console.Error.WriteLine("可订阅的 Topic 后缀为 telemetry、attributes、event、3A。");
    return 2;
}
string[] suffixes = args.Length == 0 ? ["telemetry"] : args.Distinct().ToArray();
var prefix = $"vdm/{device}/";
var factory = new MqttFactory();
using var client = factory.CreateMqttClient();
var options = new MqttClientOptionsBuilder().WithTcpServer(host, port);
if (Environment.GetEnvironmentVariable("MQTT_USERNAME") is { Length: > 0 } username)
    options.WithCredentials(username, Environment.GetEnvironmentVariable("MQTT_PASSWORD"));

var subscriptions = factory.CreateSubscribeOptionsBuilder();
foreach (var suffix in suffixes)
    subscriptions.WithTopicFilter(f => f.WithTopic(prefix + suffix)
        .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce));

client.ApplicationMessageReceivedAsync += e =>
{
    var message = e.ApplicationMessage;
    try
    {
        var suffix = message.Topic[prefix.Length..];
        Console.WriteLine($"{message.Topic} {Decode(suffix, message.PayloadSegment, format)}");
    }
    catch (Exception ex) when (ex is JsonException or InvalidProtocolBufferException or InvalidDataException)
    {
        Console.Error.WriteLine($"DECODE_ERROR {message.Topic} {ex.Message}");
    }
    return Task.CompletedTask;
};

using var stop = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.Cancel(); };
var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
client.DisconnectedAsync += _ => { disconnected.TrySetResult(); return Task.CompletedTask; };
try
{
    await client.ConnectAsync(options.Build(), stop.Token);
    var result = await client.SubscribeAsync(subscriptions.Build(), stop.Token);
    foreach (var item in result.Items)
        if ((int)item.ResultCode >= 128)
            throw new IOException($"订阅 {item.TopicFilter.Topic} 失败，Broker 返回 {item.ResultCode}");
    Console.WriteLine($"READY {string.Join(", ", suffixes.Select(s => prefix + s))}");
    await disconnected.Task.WaitAsync(stop.Token);
    throw new IOException("Broker 已断开连接");
}
catch (OperationCanceledException) when (stop.IsCancellationRequested)
{
    if (client.IsConnected)
        await client.DisconnectAsync();
    return 0;
}
catch (Exception ex)
{
    Console.Error.WriteLine($"MQTT_ERROR {ex.Message}");
    return 1;
}

static string Decode(string suffix, ArraySegment<byte> bytes, string format)
{
    if (format == "json")
    {
        using var document = JsonDocument.Parse(bytes.AsMemory());
        if (document.RootElement.ValueKind != JsonValueKind.Object)
            throw new InvalidDataException("JSON 根节点必须为对象");
        return document.RootElement.GetRawText();
    }

    IMessage message = suffix switch
    {
        "telemetry" => Telemetry.Parser.ParseFrom(bytes.AsSpan()),
        "attributes" => Attributes.Parser.ParseFrom(bytes.AsSpan()),
        "event" => Event.Parser.ParseFrom(bytes.AsSpan()),
        "3A" => Alarm.Parser.ParseFrom(bytes.AsSpan()),
        _ => throw new InvalidDataException($"未知 Topic 后缀 {suffix}")
    };
    var version = message.Descriptor.FindFieldByName("schema_version").Accessor.GetValue(message);
    if (!version.Equals(1u))
        throw new InvalidDataException($"不支持 schema_version={version}");
    return JsonFormatter.Default.Format(message);
}
