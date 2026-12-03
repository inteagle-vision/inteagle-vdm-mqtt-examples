# Broker 与协议

业务平台与设备连接同一个 MQTT Broker。**默认推荐 Protobuf**（JSON 仅作兼容，收发双方格式必须一致）；图片与告警证据包始终为二进制。

| Topic | Protobuf 根消息 | 方向 | 说明 |
| --- | --- | --- | --- |
| `vdm/{deviceId}/telemetry` | `Telemetry` | 设备上报 | 遥测数据（位移 / 环境 / 设备状态） |
| `vdm/{deviceId}/3A` | `Alarm` | 设备上报 | 3A 告警（按需） |
| `vdm/{deviceId}/event` | `Event` | 设备上报 | 事件与告警抓拍通知（按需） |
| `vdm/{deviceId}/image` | 二进制图片 / 图像包分块 | 设备上报 | 普通图片或告警抓拍（按需） |
| `vdm/{deviceId}/attributes` | `Attributes` | 设备上报 | 设备属性（按需） |
| `vdm/{deviceId}/rpc/req` | `RpcRequest` | 平台下发 | RPC 指令（可选） |
| `vdm/{deviceId}/rpc/resp` | `RpcResponse` | 设备响应 | RPC 响应（可选） |

## Schema

- 协议源文件：[inteagle_vdm_mqtt_v1.proto](../proto/inteagle_vdm_mqtt_v1.proto)，`schema_version` 固定为 `1`。
- 位移单位 **mm**：Protobuf 位于 `displacement.targets[].dx/dy/dz`，JSON 位于 `disp.d[标靶ID].dx/dy/dz`。每个数组为一批采样点，未上报的轴为空数组（不等于 `0`）。
- 完整字段与错误码见 [Inteagle VDM API 文档](https://docs.inteagle.com/zh-cn/docs/devices/vdm/spec/)。

```bash
sha256sum --check proto/SHA256SUMS
```

告警与抓拍规则见 [examples/alarms/README.md](../examples/alarms/README.md)。
