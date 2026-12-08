using System.Text;
using Google.Protobuf;
using Inteagle.Vdm.Mqtt;
using Inteagle.Vdm.Mqtt.V1;
using MQTTnet;
using MQTTnet.Server;

internal static class MultiDeviceSmoke
{
    internal static async Task RunAsync(MqttServer broker, int port, bool wildcard)
    {
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ready = new TaskCompletionSource<IReadOnlyList<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var complete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new List<VdmDisplacement>();
        var errors = new List<string>();
        VdmPayloadFormat? Resolve(string id) => id switch
        {
            "J" => VdmPayloadFormat.Json, "P" => VdmPayloadFormat.Protobuf, _ => null
        };
        var receiver = VdmReceiver.RunDisplacementsAsync(new("127.0.0.1", port), Resolve, batch =>
        {
            received.Add(batch);
            if (received.Count == 2) complete.SetResult();
            return Task.CompletedTask;
        }, stop.Token, wildcard ? null : ["J", "P", "J"], (topic, _) => errors.Add(topic), ready.SetResult);
        try
        {
            var topics = await ready.Task.WaitAsync(stop.Token);
            if (!topics.SequenceEqual(wildcard ? ["vdm/+/telemetry"] : new[] { "vdm/J/telemetry", "vdm/P/telemetry" }) ||
                (await broker.GetClientsAsync()).Count != 1) throw new Exception("Expected one connection and requested filters");
            async Task Send(string id, byte[] data)
            {
                var packet = new MqttApplicationMessageBuilder().WithTopic($"vdm/{id}/telemetry").WithPayload(data).Build();
                await broker.InjectApplicationMessage(new InjectedMqttApplicationMessage(packet));
            }
            await Send("UNKNOWN", []);
            await Send("J", Encoding.UTF8.GetBytes("""{"disp":{"d":{"T":{"dx":"bad"}}}}"""));
            await Send("J", Encoding.UTF8.GetBytes("""{"env":{}}"""));
            var pb = new Telemetry { SchemaVersion = 1, Displacement = new() { SampleFrequencyHz = 10 } };
            pb.Displacement.Targets.Add(new TargetDisplacementSeries { TargetId = "T", Dx = { 0, 1 }, Dz = { -2, 3 } });
            await Send("P", pb.ToByteArray());
            await Send("J", Encoding.UTF8.GetBytes("""{"disp":{"f":10,"d":{"T":{"dx":[0,1],"dz":[-2,3]}}}}"""));
            await complete.Task.WaitAsync(stop.Token);
            if (!received.Select(v => v.DeviceId).SequenceEqual(["P","J"]) ||
                !errors.SequenceEqual(wildcard ? ["vdm/UNKNOWN/telemetry","vdm/J/telemetry"] : new[] { "vdm/J/telemetry" }))
                throw new Exception("Routing or error isolation failed");
            foreach (var batch in received)
            {
                var t = batch.Targets.Single();
                if (batch.SampleFrequencyHz != 10 || t.TargetId != "T" || t.Dy.Count != 0 ||
                    !t.Dx.SequenceEqual([0f,1f]) || !t.Dz.SequenceEqual([-2f,3f])) throw new Exception("Invalid displacement");
            }
            Console.WriteLine($"PASS single connection mixed device formats, wildcard={wildcard}");
        }
        finally
        {
            await stop.CancelAsync();
            try { await receiver; } catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
        }
    }
}
