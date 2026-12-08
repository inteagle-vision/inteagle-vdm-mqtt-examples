using System.Text.Json;
using Inteagle.Vdm.Mqtt.V1;

namespace Inteagle.Vdm.Mqtt;

public sealed record VdmTargetSamples(string TargetId, IReadOnlyList<float> Dx, IReadOnlyList<float> Dy,
    IReadOnlyList<float> Dz);

public sealed record VdmDisplacement(string DeviceId, int? SampleFrequencyHz, IReadOnlyList<VdmTargetSamples> Targets)
{
    public static VdmDisplacement? Decode(string topic, ReadOnlyMemory<byte> payload,
        Func<string, VdmPayloadFormat?> resolveFormat)
    {
        ArgumentNullException.ThrowIfNull(resolveFormat);
        var parts = topic.Split('/');
        if (parts.Length != 3 || parts[0] != "vdm" || parts[2] != "telemetry" || !VdmReceiver.ValidDevice(parts[1]))
            throw new InvalidDataException($"无效的设备遥测 Topic：{topic}");
        var id = parts[1];
        var format = resolveFormat(id);
        if (format is not (VdmPayloadFormat.Protobuf or VdmPayloadFormat.Json))
            throw new InvalidDataException($"设备 {id} 未配置有效的报文格式");

        var report = VdmReport.Decode(topic, payload, format.Value);
        int? frequency = null;
        var targets = new List<VdmTargetSamples>();
        if (report is VdmReport.Protobuf { Value: Telemetry telemetry })
        {
            if (telemetry.Displacement is not { } batch) return null;
            if (batch.SampleFrequencyHz > 60) throw new InvalidDataException("采样频率超出范围");
            if (batch.SampleFrequencyHz != 0) frequency = (int)batch.SampleFrequencyHz;
            foreach (var target in batch.Targets)
                targets.Add(new(target.TargetId, target.Dx, target.Dy, target.Dz));
        }
        else if (report is VdmReport.Json json)
        {
            if (!json.Value.TryGetProperty("disp", out var batch)) return null;
            if (batch.ValueKind != JsonValueKind.Object || !batch.TryGetProperty("d", out var data) ||
                data.ValueKind != JsonValueKind.Object)
                throw new InvalidDataException("disp.d 必须为标靶对象");
            if (batch.TryGetProperty("f", out var f))
            {
                if (f.ValueKind != JsonValueKind.Number || !f.TryGetInt32(out var hz) || hz is < 1 or > 60)
                    throw new InvalidDataException("disp.f 必须为 1..60 的整数");
                frequency = hz;
            }
            foreach (var target in data.EnumerateObject())
            {
                if (target.Value.ValueKind != JsonValueKind.Object) throw new InvalidDataException("无效的标靶对象");
                targets.Add(new(target.Name, ReadAxis(target.Value, "dx"), ReadAxis(target.Value, "dy"), ReadAxis(target.Value, "dz")));
            }
        }
        foreach (var target in targets)
        {
            if (string.IsNullOrWhiteSpace(target.TargetId)) throw new InvalidDataException("缺少标靶 ID");
            var size = Math.Max(target.Dx.Count, Math.Max(target.Dy.Count, target.Dz.Count));
            foreach (var axis in new[] { target.Dx, target.Dy, target.Dz })
                if (axis.Count != 0 && (axis.Count != size || axis.Any(v => !float.IsFinite(v))))
                    throw new InvalidDataException($"标靶 {target.TargetId} 位移样本无效");
        }
        return new(id, frequency, targets);
    }

    private static float[] ReadAxis(JsonElement target, string name)
    {
        if (!target.TryGetProperty(name, out var axis)) return [];
        if (axis.ValueKind != JsonValueKind.Array) throw new InvalidDataException($"{name} 必须为数组");
        var values = new float[axis.GetArrayLength()];
        int i = 0;
        foreach (var sample in axis.EnumerateArray())
        {
            if (sample.ValueKind != JsonValueKind.Number || !sample.TryGetSingle(out values[i++]))
                throw new InvalidDataException($"{name} 含有无效的位移样本");
        }
        return values;
    }
}
