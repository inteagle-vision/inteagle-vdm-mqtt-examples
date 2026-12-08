using System.Security.Cryptography;
using System.Text.Json;
using Google.Protobuf;
using Inteagle.Vdm.Mqtt.V1;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Protocol;

namespace Inteagle.Vdm.Mqtt;

public static class VdmSettings
{
    public static async Task SetSampleFrequencyAsync(VdmConnection connection, int hz,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        if (hz is < 1 or > 60)
            throw new ArgumentOutOfRangeException(nameof(hz), "采样频率必须为 1..60 Hz 的整数");
        var options = connection.BuildOptions();
        var id = RandomNumberGenerator.GetInt32(1, int.MaxValue);
        var prefix = $"vdm/{connection.DeviceId}/rpc/";
        var reply = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var factory = new MqttFactory();
        using var client = factory.CreateMqttClient();
        client.ApplicationMessageReceivedAsync += e =>
        {
            var message = e.ApplicationMessage;
            if (message.Topic != prefix + "resp" || message.Retain) return Task.CompletedTask;
            try
            {
                if (connection.Format == VdmPayloadFormat.Protobuf)
                {
                    var response = RpcResponse.Parser.ParseFrom(message.PayloadSegment.AsSpan());
                    if (response.ReqId == id && response.SchemaVersion == 1 &&
                        (response.Code != 0 || response.SetAttr != null))
                        reply.TrySetResult(response.Code);
                }
                else
                {
                    using var doc = JsonDocument.Parse(message.PayloadSegment.AsMemory());
                    var root = doc.RootElement;
                    if (root.ValueKind == JsonValueKind.Object && root.TryGetProperty("reqId", out var reqId) &&
                        reqId.ValueKind == JsonValueKind.Number && reqId.TryGetInt32(out var receivedId) && receivedId == id &&
                        root.TryGetProperty("code", out var code) && code.ValueKind == JsonValueKind.Number && code.TryGetInt32(out var value))
                        reply.TrySetResult(value);
                }
            }
            catch (JsonException) { /* Other RPC traffic can share this topic. */ }
            catch (InvalidProtocolBufferException) { /* Ignore undecodable responses. */ }
            return Task.CompletedTask;
        };
        client.DisconnectedAsync += _ =>
        {
            reply.TrySetException(new IOException("等待设备回执时 MQTT 连接已断开"));
            return Task.CompletedTask;
        };

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(30));
        var token = deadline.Token;
        try
        {
            await client.ConnectAsync(options, token).ConfigureAwait(false);
            var subscriptions = factory.CreateSubscribeOptionsBuilder().WithTopicFilter(f => f
                .WithTopic(prefix + "resp").WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)).Build();
            var sub = await client.SubscribeAsync(subscriptions, token).ConfigureAwait(false);
            if (sub.Items.Any(item => (int)item.ResultCode >= 128))
                throw new IOException("Broker 拒绝订阅 RPC 响应");
            var payload = connection.Format == VdmPayloadFormat.Json
                ? JsonSerializer.SerializeToUtf8Bytes(new { reqId = id, method = "setAttr", @params = new { sampleFreq = hz } })
                : new RpcRequest { SchemaVersion = 1, ReqId = id, SetAttr = new SetAttributesRequest { SampleFrequencyHz = (uint)hz } }.ToByteArray();
            var request = new MqttApplicationMessageBuilder().WithTopic(prefix + "req").WithPayload(payload)
                .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build();
            var sent = await client.PublishAsync(request, token).ConfigureAwait(false);
            if (!sent.IsSuccess) throw new IOException($"Broker 拒绝发布 RPC 请求：{sent.ReasonCode}");
            var code = await reply.Task.WaitAsync(token).ConfigureAwait(false);
            if (code != 0) throw new IOException($"设备拒绝 setAttr，code={code}");
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && deadline.IsCancellationRequested)
        {
            throw new TimeoutException("30 秒内未完成 setAttr 请求并收到匹配的设备回执");
        }
        finally
        {
            if (client.IsConnected) await client.DisconnectAsync().ConfigureAwait(false);
        }
    }
}
