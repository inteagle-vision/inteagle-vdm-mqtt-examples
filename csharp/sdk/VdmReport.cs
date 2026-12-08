using System.Text.Json;
using Google.Protobuf;
using Inteagle.Vdm.Mqtt.V1;

namespace Inteagle.Vdm.Mqtt;

public enum VdmPayloadFormat { Protobuf, Json }

public abstract record VdmReport(string Topic)
{
    public sealed record Protobuf(string MessageTopic, IMessage Value) : VdmReport(MessageTopic);
    public sealed record Json(string MessageTopic, JsonElement Value) : VdmReport(MessageTopic);

    public static VdmReport Decode(string topic, ReadOnlyMemory<byte> payload, VdmPayloadFormat format)
    {
        var parts = topic.Split('/');
        if (parts.Length != 3 || parts[0] != "vdm" || !VdmReceiver.ValidDevice(parts[1]) ||
            !VdmReceiver.ValidSuffix(parts[2]))
            throw new ArgumentException($"不支持的设备上报 Topic {topic}", nameof(topic));

        if (format == VdmPayloadFormat.Json)
        {
            using var document = JsonDocument.Parse(payload);
            if (document.RootElement.ValueKind != JsonValueKind.Object)
                throw new InvalidDataException("JSON 根节点必须为对象");
            return new Json(topic, document.RootElement.Clone());
        }
        if (format != VdmPayloadFormat.Protobuf)
            throw new ArgumentOutOfRangeException(nameof(format));

        IMessage message = parts[2] switch
        {
            "telemetry" => Telemetry.Parser.ParseFrom(payload.Span),
            "attributes" => Attributes.Parser.ParseFrom(payload.Span),
            "event" => Event.Parser.ParseFrom(payload.Span),
            "3A" => Alarm.Parser.ParseFrom(payload.Span),
            _ => throw new ArgumentException(nameof(topic))
        };
        var version = (uint)message.Descriptor.FindFieldByName("schema_version").Accessor.GetValue(message);
        if (version != 1)
            throw new InvalidDataException($"不支持 schema_version={version}");
        return new Protobuf(topic, message);
    }
}
