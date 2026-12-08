# C# 接收 VDM 设备上报

## Windows 快速开始：下载 EXE 并接收位移

1. 下载 [Inteagle.Vdm.Mqtt.Cli.exe](prebuilt/win-x64/Inteagle.Vdm.Mqtt.Cli.exe?raw=true)，保存到 Windows x64 电脑。EXE 已内置 .NET 运行时。
2. 在文件资源管理器打开 EXE 所在文件夹，在地址栏输入 `powershell` 并回车。新窗口的当前目录就是 EXE 所在目录。
3. 在下面的命令中填入**设备连接的 MQTT Broker** 地址、端口和**实际设备 ID**。如果 Broker 允许匿名连接，可省略用户名和密码两行。在同一个 PowerShell 窗口执行整段命令。

```powershell
$env:MQTT_HOST = "YOUR_BROKER_HOST"
$env:MQTT_PORT = "1883"
$env:MQTT_USERNAME = "YOUR_USERNAME"
$env:MQTT_PASSWORD = "YOUR_PASSWORD"
$env:VDM_DEVICE_ID = "YOUR_DEVICE_ID"

.\Inteagle.Vdm.Mqtt.Cli.exe
```

默认格式是 Protobuf。设备配置为 JSON 时，先执行 `$env:VDM_PAYLOAD_FORMAT = "json"` 再启动 EXE。接收账号需要所选设备遥测 Topic 的订阅权限。

**如何判断接收成功**　以设备 `DEMO001` 为例，第一行 `READY` 表示订阅成功。设备开始测量并上报后，控制台才会出现第二行这样的数据：

```text
READY vdm/DEMO001/telemetry
vdm/DEMO001/telemetry { "schemaVersion": 1, "displacement": { "targets": [ { "targetId": "T1", "dx": [ 0.25 ], "dy": [ -0.5 ] } ] } }
```

这里标靶 `T1` 的 X、Y 位移分别为 0.25 mm 和 −0.5 mm。若一直只看到 `READY`，可核对设备 ID、Broker 地址，以及设备是否已开启测量。按 `Ctrl+C` 停止接收。

**调整采样频率（可选）**　在同一窗口停止接收后，执行 `.\Inteagle.Vdm.Mqtt.Cli.exe --set-sample-frequency 10` 可设为每秒采样 10 次。看到 `OK` 表示设备已确认。再次运行 `.\Inteagle.Vdm.Mqtt.Cli.exe` 即可继续看位移。[频率范围与 RPC 权限](#设置位移测量采样频率)

## 在自己的项目中使用类库

[Inteagle.Vdm.Mqtt](sdk/Inteagle.Vdm.Mqtt.csproj) 是独立的 .NET 10 类库。[控制台示例](Program.cs) 通过项目引用调用同一套公开 API。要在自己的项目中使用，可从仓库根目录添加引用（将业务项目路径替换为实际路径）。

```bash
dotnet add /path/to/MyApp.csproj reference csharp/sdk/Inteagle.Vdm.Mqtt.csproj
```

以下代码可作为控制台应用的 Program.cs。默认订阅指定设备的遥测，从 Protobuf 强类型对象中读取每个标靶的位移数组，单位为 mm。

```csharp
using Inteagle.Vdm.Mqtt;
using Inteagle.Vdm.Mqtt.V1;

var connection = new VdmConnection("127.0.0.1", "DEMO001");
using var stop = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.Cancel(); };
try
{
    await VdmReceiver.RunAsync(connection, report =>
    {
        if (report is VdmReport.Protobuf { Value: Telemetry { Displacement: { } batch } })
        {
            foreach (var target in batch.Targets)
                Console.WriteLine($"{target.TargetId} dx=[{string.Join(", ", target.Dx)}] dy=[{string.Join(", ", target.Dy)}] dz=[{string.Join(", ", target.Dz)}]");
        }
        return Task.CompletedTask;
    }, stop.Token);
}
catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
```

设备使用 JSON 时，将连接参数设为 `Format: VdmPayloadFormat.Json`，在回调中匹配 `VdmReport.Json`，其 `Value` 为 `JsonElement`。通过 `suffixes` 参数可选订阅 `telemetry`、`attributes`、`event`、`3A`。业务系统已有 MQTT 客户端时，可直接调用 `VdmReport.Decode(topic, payload, format)` 解析收到的消息。

要通过内部 NuGet 源分发，在仓库根目录执行 `dotnet pack csharp/sdk -c Release -o ./packages`。生成的包包含协议消息类；使用方安装包后即可引用上面的命名空间。

### 一条 MQTT 连接接收多台设备的位移

服务连接一次 Broker，就能同时接收 JSON 和 Protobuf 设备的遥测。下面的代码可放进 .NET 服务的异步方法中，`stoppingToken` 使用服务的取消令牌。将示例设备 ID 替换为现场值。

```csharp
using Inteagle.Vdm.Mqtt;

var formats = new Dictionary<string, VdmPayloadFormat>
{
    ["DEVICE_A"] = VdmPayloadFormat.Json,
    ["DEVICE_B"] = VdmPayloadFormat.Protobuf
};
VdmPayloadFormat? ResolveFormat(string id) =>
    formats.TryGetValue(id, out var format) ? format : null;

var broker = new VdmBroker("YOUR_BROKER_HOST", 1883,
    Environment.GetEnvironmentVariable("MQTT_USERNAME"),
    Environment.GetEnvironmentVariable("MQTT_PASSWORD"));

await VdmReceiver.RunDisplacementsAsync(broker, ResolveFormat, batch =>
{
    foreach (var target in batch.Targets)
        Console.WriteLine($"{batch.DeviceId}/{target.TargetId} {batch.SampleFrequencyHz} Hz " +
            $"dx=[{string.Join(", ", target.Dx)}] dy=[{string.Join(", ", target.Dy)}] dz=[{string.Join(", ", target.Dz)}]");
    return Task.CompletedTask;
}, stoppingToken, deviceIds: formats.Keys,
   onDecodeError: (topic, error) => Console.Error.WriteLine($"{topic} {error.Message}"));
```

- **指定设备**：传入 `deviceIds` 会在一条连接上订阅清单中各设备的精确遥测 Topic。列表在启动时读取。
- **通配订阅**：省略 `deviceIds` 会订阅 `vdm/+/telemetry`，账号需要该订阅权限。每条报文都会调用 `ResolveFormat`；新增设备可通过线程安全的配置表提供其格式。
- **位移结果**：`DeviceId` 来自 Topic，`SampleFrequencyHz` 是本批采样频率，缺失时为 `null`。`Targets` 保留各标靶的采样顺序，三轴单位均为 mm；缺失的轴返回空列表，实测零值保留。
- **异常处理**：未知设备和无效位移报文通过 `onDecodeError` 报告，接收端继续处理后续消息。环境或设备状态等遥测不会触发位移回调。业务回调自身抛出的异常会结束接收任务。

如果服务已经订阅了 `vdm/+/telemetry`，在现有 MQTT 消息回调中直接解析即可：

```csharp
var batch = VdmDisplacement.Decode(topic, payload, ResolveFormat);
if (batch != null)
    await HandleDisplacementAsync(batch);
```

`payload` 为 `ReadOnlyMemory<byte>`。`HandleDisplacementAsync` 代表业务侧处理方法。直接调用解码器时，由调用方在单条消息边界处理格式错误；该入口不创建 MQTT 连接。

## 运行随库示例

从源码运行需安装 .NET 10 SDK。在仓库根目录执行以下命令，首次构建会从 NuGet 还原依赖，并从仓库的 [Protobuf 协议](../proto/inteagle_vdm_mqtt_v1.proto) 生成 C# 消息类。

**Linux / macOS**

```bash
export MQTT_HOST=127.0.0.1
export MQTT_PORT=1883
export VDM_DEVICE_ID=YOUR_DEVICE_ID
dotnet run --project csharp
```

**Windows PowerShell**

```powershell
$env:MQTT_HOST = "127.0.0.1"
$env:MQTT_PORT = "1883"
$env:VDM_DEVICE_ID = "YOUR_DEVICE_ID"
dotnet run --project csharp
```

将地址和设备 ID 替换为现场值。示例使用 MQTT TCP，默认端口为 1883。Broker 要求认证时，设置环境变量 `MQTT_USERNAME` 和 `MQTT_PASSWORD`。默认使用 Protobuf，设备配置为 JSON 时将 `VDM_PAYLOAD_FORMAT` 设为 `json`。

默认只订阅 `vdm/{deviceId}/telemetry`。看到 `READY` 表示 Broker 已接受订阅。设备上报后，每条输出包含完整 Topic 和解码后的数据。Protobuf 位移数组在 `displacement.targets[].dx/dy/dz`，JSON 位移数组在 `disp.d[标靶ID].dx/dy/dz`，单位均为 mm。

需要同时接收属性、事件或告警时，将所需 Topic 后缀作为参数传入。

```bash
dotnet run --project csharp -- telemetry attributes event 3A
```

按 Ctrl+C 退出。单条报文格式错误会输出 `DECODE_ERROR` 并继续接收。连接或订阅失败会输出 `MQTT_ERROR` 并以非零状态退出。接入业务逻辑时，可在 [Program.cs](Program.cs) 的消息回调中处理数据，Protobuf 分支可直接读取生成的强类型对象。

## 本机验证数据接收

将设备 ID 设为 `DEMO001`、格式设为 `json`，连接本机测试 Broker。看到 `READY` 后，在另一终端执行以下命令。

```bash
mosquitto_pub -h 127.0.0.1 -p 1883 -t vdm/DEMO001/telemetry \
  -m '{"disp":{"d":{"T1":{"dx":[0.25],"dy":[-0.5]}}}}'
```

接收端应打印 `vdm/DEMO001/telemetry` 和标靶 T1 的两个位移数组。

验证默认的 Protobuf 模式时，设置 `VDM_PAYLOAD_FORMAT=protobuf` 并重启接收端。安装了 `protoc` 的终端可在仓库根目录发送同一组位移。

```bash
echo 'schema_version: 1 displacement { targets { target_id: "T1" dx: 0.25 dy: -0.5 } }' |
  protoc -I proto --encode=inteagle.vdm.mqtt.v1.Telemetry inteagle_vdm_mqtt_v1.proto |
  mosquitto_pub -h 127.0.0.1 -p 1883 -t vdm/DEMO001/telemetry -s
```

## 设置位移测量采样频率

默认使用 Protobuf，省略 `VDM_PAYLOAD_FORMAT` 即可。沿用接收示例的连接参数。账号需要发布 `vdm/{deviceId}/rpc/req` 和订阅 `vdm/{deviceId}/rpc/resp` 的权限。设备在线时，以下命令将采样频率设为 10 Hz，收到设备的成功回执后打印确认并退出。

```powershell
.\Inteagle.Vdm.Mqtt.Cli.exe --set-sample-frequency 10
```

从源码运行可用 `dotnet run --project csharp -- --set-sample-frequency 10`。类库入口为 `await VdmSettings.SetSampleFrequencyAsync(connection, 10, cancellationToken);`。有效范围为整数 1–60 Hz。参数控制每秒采样数，每包 MQTT 位移报文可以包含多个样本。未指定设置命令时，程序仅订阅上报。
