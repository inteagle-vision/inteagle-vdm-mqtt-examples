# Inteagle VDM MQTT 接入示例

VDM 设备 MQTT 接入示例与 SDK。**默认推荐 Protobuf**（JSON 仅作兼容）。

1. **接位移**：订阅 `vdm/{deviceId}/telemetry`，无需对接 RPC。
2. **接告警（可选）**：订阅 `vdm/{deviceId}/3A`（抓拍再订 `event`、`image`）。
3. **调 RPC（可选）**：按需选接少量接口（如 `getAttr`、`getTargets`、`listAlarmHistory`）。

| 语言 | 入口 | 说明 |
| --- | --- | --- |
| **C** | [c/README.md](c/README.md) | 上位机搭配 NanoMQ 收 Protobuf 位移，便于二次开发转发/业务处理 |
| **C# / .NET** | [csharp/README.md](csharp/README.md) | 独立 .NET 类库与控制台示例，支持 Protobuf / JSON 位移、属性、事件和告警 |
| **Java** | [java/README.md](java/README.md) | 独立 SDK 与示例（JDK 17 / 21） |
| **Python** | [python/README.md](python/README.md) | 位移接收、属性查询、告警与抓拍 |
| **Go** | [go/README.md](go/README.md) | 位移接收、属性查询、告警与抓拍 |
| **JavaScript / TS** | [javascript/README.md](javascript/README.md) | 位移接收、属性查询、告警与抓拍 |

## 参考文档

- [在线 API 文档](https://docs.inteagle.com/zh-cn/docs/devices/vdm/)
- [Broker 与 Topic / Schema](docs/protocol.md)
- [Docker 联调 / 本地 NanoMQ](docs/docker.md)
- [告警规则与幂等说明](examples/alarms/README.md)
- Java IDEA 启动见 [java/example/README.md](java/example/README.md)（首次使用先按 [java/README.md](java/README.md) 本地安装）

许可证：[Apache-2.0](LICENSE)
