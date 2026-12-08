using System.Text.Json;
using Google.Protobuf;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Protocol;

namespace Inteagle.Vdm.Mqtt;

public sealed record VdmConnection(string Host, string DeviceId, int Port = 1883,
    VdmPayloadFormat Format = VdmPayloadFormat.Protobuf, string? Username = null, string? Password = null)
{
    internal MqttClientOptions BuildOptions()
    {
        if (!VdmReceiver.ValidDevice(DeviceId) || !Enum.IsDefined(Format))
            throw new ArgumentException("请检查 MQTT_HOST、VDM_DEVICE_ID、MQTT_PORT 和 VDM_PAYLOAD_FORMAT。");
        return new VdmBroker(Host, Port, Username, Password).BuildOptions();
    }

    public override string ToString() => $"{Host}:{Port}/vdm/{DeviceId} ({Format})";
}

public sealed record VdmBroker(string Host, int Port = 1883, string? Username = null, string? Password = null)
{
    internal MqttClientOptions BuildOptions()
    {
        if (string.IsNullOrWhiteSpace(Host) || Port is < 1 or > 65535)
            throw new ArgumentException("请检查 MQTT_HOST 和 MQTT_PORT。");
        var options = new MqttClientOptionsBuilder().WithTcpServer(Host, Port);
        if (!string.IsNullOrEmpty(Username))
            options.WithCredentials(Username, Password);
        return options.Build();
    }

    public override string ToString() => $"{Host}:{Port}";
}

public static class VdmReceiver
{
    internal static bool ValidDevice(string? device) =>
        !string.IsNullOrWhiteSpace(device) && device.IndexOfAny(['/', '#', '+', '\0']) < 0;

    internal static bool ValidSuffix(string suffix) => suffix is "telemetry" or "attributes" or "event" or "3A";

    public static Task RunAsync(VdmConnection connection, Func<VdmReport, Task> onReport,
        CancellationToken cancellationToken = default, IEnumerable<string>? suffixes = null,
        Action<string, Exception>? onDecodeError = null, Action<IReadOnlyList<string>>? onReady = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(onReport);
        var options = connection.BuildOptions();
        var selected = (suffixes ?? ["telemetry"]).Distinct().ToArray();
        if (selected.Length == 0 || selected.Any(s => !ValidSuffix(s)))
            throw new ArgumentException("可订阅的 Topic 后缀为 telemetry、attributes、event、3A。", nameof(suffixes));
        var topics = selected.Select(s => $"vdm/{connection.DeviceId}/{s}").ToArray();

        return ReceiveAsync(options, topics, (topic, bytes) => VdmReport.Decode(topic, bytes, connection.Format),
            onReport, cancellationToken, onDecodeError, onReady);
    }

    public static Task RunDisplacementsAsync(VdmBroker broker, Func<string, VdmPayloadFormat?> resolveFormat,
        Func<VdmDisplacement, Task> onDisplacement, CancellationToken cancellationToken = default,
        IEnumerable<string>? deviceIds = null, Action<string, Exception>? onDecodeError = null,
        Action<IReadOnlyList<string>>? onReady = null)
    {
        ArgumentNullException.ThrowIfNull(broker);
        ArgumentNullException.ThrowIfNull(resolveFormat);
        ArgumentNullException.ThrowIfNull(onDisplacement);
        string[] topics = ["vdm/+/telemetry"];
        if (deviceIds != null)
        {
            var ids = deviceIds.Distinct(StringComparer.Ordinal).ToArray();
            if (ids.Length == 0 || ids.Any(id => !ValidDevice(id)))
                throw new ArgumentException("请提供有效的设备 ID 列表", nameof(deviceIds));
            topics = ids.Select(id => $"vdm/{id}/telemetry").ToArray();
        }
        return ReceiveAsync(broker.BuildOptions(), topics,
            (topic, bytes) => VdmDisplacement.Decode(topic, bytes, resolveFormat),
            onDisplacement, cancellationToken, onDecodeError, onReady);
    }

    private static async Task ReceiveAsync<T>(MqttClientOptions options, string[] topics,
        Func<string, ReadOnlyMemory<byte>, T?> decode, Func<T, Task> onReport, CancellationToken cancellationToken,
        Action<string, Exception>? onDecodeError, Action<IReadOnlyList<string>>? onReady) where T : class
    {
        var factory = new MqttFactory();
        using var client = factory.CreateMqttClient();
        var subscriptions = factory.CreateSubscribeOptionsBuilder();
        foreach (var topic in topics)
            subscriptions.WithTopicFilter(f => f.WithTopic(topic).WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce));

        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        client.DisconnectedAsync += _ => { ended.TrySetResult(); return Task.CompletedTask; };
        client.ApplicationMessageReceivedAsync += async e =>
        {
            var packet = e.ApplicationMessage;
            try
            {
                T? report;
                try
                {
                    report = decode(packet.Topic, packet.PayloadSegment.AsMemory());
                }
                catch (Exception ex) when (ex is JsonException or InvalidProtocolBufferException or InvalidDataException)
                {
                    onDecodeError?.Invoke(packet.Topic, ex);
                    return;
                }
                if (report != null) await onReport(report).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                ended.TrySetException(ex);
            }
        };

        try
        {
            await client.ConnectAsync(options, cancellationToken).ConfigureAwait(false);
            var result = await client.SubscribeAsync(subscriptions.Build(), cancellationToken).ConfigureAwait(false);
            foreach (var item in result.Items)
                if ((int)item.ResultCode >= 128)
                    throw new IOException($"订阅 {item.TopicFilter.Topic} 失败，Broker 返回 {item.ResultCode}");
            onReady?.Invoke(topics);
            await ended.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            throw new IOException("Broker 已断开连接");
        }
        finally
        {
            if (client.IsConnected)
                await client.DisconnectAsync().ConfigureAwait(false);
        }
    }
}
