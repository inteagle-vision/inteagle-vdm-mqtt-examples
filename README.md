# Inteagle VDM MQTT 接入示例

VDM 设备 MQTT 接入示例与 SDK。**默认推荐 Protobuf 协议**（JSON 仅作兼容）。

## 按需对接步骤

1. **接位移（必选）**：订阅 `vdm/{deviceId}/telemetry`，无需 `rpc/req` 权限，无需接 RPC。
2. **接告警（按需）**：订阅 `vdm/{deviceId}/3A`（需要抓拍再订 `event`、`image`）；规则在 App 配好即可。
3. **选接 RPC（按需）**：仅按业务需要挑少量接口（如 `getAttr`、`getTargets`、`listAlarmHistory`），无需全接。

## 选择开发语言

| 语言 | 入口 | 说明 |
| --- | --- | --- |
| **C** | [c/README.md](c/README.md) | 上位机搭配 NanoMQ 收 Protobuf 位移，便于二次开发转发/业务处理 |
| **Java** | [java/README.md](java/README.md) | 独立 SDK 与示例（JDK 17 / 21） |
| **Python** | [python/README.md](python/README.md) | 位移接收、属性查询、告警与抓拍 |
| **Go** | [go/README.md](go/README.md) | 位移接收、属性查询、告警与抓拍 |
| **JavaScript / TS** | [javascript/README.md](javascript/README.md) | 位移接收、属性查询、告警与抓拍 |

## 公共参考

- [Broker 与 Topic / Protobuf Schema](docs/protocol.md)
- [Docker 多语言联调 / 本地 NanoMQ](docs/docker.md)
- [告警业务规则与幂等说明](examples/alarms/README.md)
- Java IDEA 启动见 [java/example/README.md](java/example/README.md)（SDK 尚未发布到 Maven Central，先按 [java/README.md](java/README.md) 本地安装）

许可证：[Apache-2.0](LICENSE)
