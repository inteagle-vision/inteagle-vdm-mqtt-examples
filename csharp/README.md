# C# 接收 VDM 设备上报

Windows x64 用户可直接下载 [Inteagle.Vdm.Mqtt.Cli.exe](prebuilt/win-x64/Inteagle.Vdm.Mqtt.Cli.exe?raw=true)，文件内置 .NET 运行时。在 PowerShell 中进入下载目录，设置下面的连接参数后运行 `.\Inteagle.Vdm.Mqtt.Cli.exe` 即可在控制台查看位移。要设置测量采样频率，运行 `.\Inteagle.Vdm.Mqtt.Cli.exe --set-sample-frequency 10`。两种用法均默认使用 Protobuf。

从源码构建需安装 .NET 10 SDK，在仓库根目录运行以下命令。接收端与设备连接同一个 MQTT Broker，账号需要所选 Topic 的订阅权限。首次构建会从 NuGet 还原依赖，并从仓库的 [Protobuf 协议](../proto/inteagle_vdm_mqtt_v1.proto) 生成 C# 消息类。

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

## 运行随库示例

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
