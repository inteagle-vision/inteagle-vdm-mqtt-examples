# VDM 位移接收示例（C / SQLite）

面向**上位机本地接入**的极简 C 示例：在上位机安装 **NanoMQ** 等 MQTT Broker 后，设备直连上位机上报 **Protobuf** 位移数据，本程序订阅 `vdm/{deviceId}/telemetry`、解码并逐采样点写入本地 SQLite；用户也可直接基于 [main.c](main.c) 二次开发，实现数据转发、告警联动或其他自定义业务处理（零外部依赖，不涉及 RPC）。

> 协议子集见 [vdm-displacement-only.proto](vdm-displacement-only.proto)（与完整 Schema [inteagle_vdm_mqtt_v1.proto](../proto/inteagle_vdm_mqtt_v1.proto) 位移字段编号一致）。其他语言见[仓库首页](../README.md)，公共协议见 [docs/protocol.md](../docs/protocol.md)。

## 1. 运行并接收位移

`c/bin/` 目录已内置 Linux x86_64（`vdm-receiver-linux`）和 Windows x64（`vdm-receiver.exe`）预编译程序，可直接运行。

> 前提：设备已开启测量并上报 **Protobuf**，账号有 `vdm/{DEVICE_ID}/telemetry` 订阅权限。

如需 Broker 认证，先设置环境变量（匿名连接跳过）：

```bash
# Linux
export MQTT_USERNAME='YOUR_USERNAME'
export MQTT_PASSWORD='YOUR_PASSWORD'

# Windows PowerShell
# $env:MQTT_USERNAME='YOUR_USERNAME'
# $env:MQTT_PASSWORD='YOUR_PASSWORD'
```

启动接收（连接上位机本机 NanoMQ 时 `HOST` 填 `127.0.0.1`，按 `Ctrl+C` 停止）：

```bash
cd c
# Linux
./bin/vdm-receiver-linux 127.0.0.1 1883 YOUR_DEVICE_ID vdm_displacement.db --arrays

# Windows PowerShell
# .\bin\vdm-receiver.exe 127.0.0.1 1883 YOUR_DEVICE_ID vdm_displacement.db --arrays
```

看到 `Subscribed` 后出现 `saved=...` 与 `ARRAY ...` 即表示已收到位移并入库：

```text
Subscribed vdm/YOUR_DEVICE_ID/telemetry
saved=240 targets=4 hz=60 first_ms=1700000000000 PB=1982 bytes
ARRAY first_ms=1700000000000 hz=60 device=YOUR_DEVICE_ID target=1 dx_mm=[0.123, 0.125, ...] dy_mm=[-0.456, ...] dz_mm=[]
```

## 2. 从源码重新编译（可选）

修改 [main.c](main.c) 后，在 `c/` 目录重新构建：

```bash
cd c
./build-linux.sh           # Linux x86_64 -> bin/vdm-receiver-linux
# ./build-windows-docker.sh # Windows x64（需 Docker）-> bin/vdm-receiver.exe
```

## 参数速查

```text
程序 HOST PORT DEVICE_ID DB_FILE [MAX_DISPLACEMENT_PACKETS] [--arrays] [--verbose]
```

| 参数 | 必填 | 说明 |
|---|:---:|---|
| `HOST` / `PORT` | 是 | MQTT 服务器域名或 IP（不带 `mqtt://`）及 TCP 端口 |
| `DEVICE_ID` | 是 | 设备 ID，自动订阅 `vdm/{DEVICE_ID}/telemetry` |
| `DB_FILE` | 是 | SQLite 路径（不存在自动创建，已存在追加，重复按主键忽略） |
| `MAX_DISPLACEMENT_PACKETS` | 否 | 收满 N 个位移包后退出；省略或 `0` 持续运行 |
| `--arrays` | 否 | 按标靶打印位移数组（`[]` 表示该轴未上报） |
| `--verbose` | 否 | 逐采样点打印（`NULL` 表示该轴未上报） |

## 数据落库与限制

- 表名 `displacement`，每行一个标靶的一个采样点，`dx/dy/dz`（单位 mm）入库前四舍五入到 3 位小数；环境和设备状态不入库。表结构与时间推算规则见 [TABLE.md](TABLE.md)。
- 仅支持 MQTT 3.1.1 TCP、QoS 0；不支持 TLS / WebSocket，断线退出后重新运行指向原 DB 文件即可续存。

## 常见排查

| 现象 | 检查项 |
|---|---|
| `Permission denied` | 执行 `chmod +x ./bin/vdm-receiver-linux` |
| `Connection failed` / `CONNECT rejected` | 核对 HOST、PORT、网络连通性及 `MQTT_USERNAME`/`MQTT_PASSWORD` |
| 只有 `Subscribed` 无 `saved` | 核对 `DEVICE_ID`，确认设备正在上报 **Protobuf** 位移 |
| 数据库无法打开 | 确认父目录存在且可写；路径含空格需加双引号 |
