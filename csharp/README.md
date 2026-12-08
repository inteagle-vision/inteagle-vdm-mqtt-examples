# C# 接收 VDM 设备上报

安装 .NET 10 SDK，在仓库根目录运行以下命令。接收端与设备连接同一个 MQTT Broker，账号需要所选 Topic 的订阅权限。首次构建会从 NuGet 还原依赖，并从仓库的 [Protobuf 协议](../proto/inteagle_vdm_mqtt_v1.proto) 生成 C# 消息类。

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
