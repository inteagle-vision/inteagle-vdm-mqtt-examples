# SQLite 数据表说明

数据库文件名：`vdm_displacement.db`。

表名：`displacement`。每行保存一个标靶的一个位移采样点，仅保存位移数据。

| 字段 | 类型 | 允许 NULL | 说明 |
|---|---|---|---|
| `device_id` | TEXT | 否 | 设备 ID |
| `target_id` | TEXT | 否 | 标靶 ID |
| `batch_start_ms` | INTEGER | 否 | 当前 PB 批次首个采样点的 UTC Unix 时间戳，单位毫秒 |
| `sample_index` | INTEGER | 否 | 标靶在当前批次内的采样序号，从 0 开始 |
| `timestamp_ms` | INTEGER | 否 | 根据批次首时间、采样序号和采样率推算的采样时间，单位毫秒 |
| `sample_frequency_hz` | INTEGER | 否 | 采样率，单位 Hz |
| `dx_mm` | REAL | 是 | X 方向位移，单位 mm，入库前四舍五入到 3 位小数 |
| `dy_mm` | REAL | 是 | Y 方向位移，单位 mm，入库前四舍五入到 3 位小数 |
| `dz_mm` | REAL | 是 | Z 方向位移，单位 mm，入库前四舍五入到 3 位小数 |

联合主键：`(device_id, target_id, batch_start_ms, sample_index)`。相同主键重复入库时忽略新记录，保留首次记录。

采样时间计算：

```text
timestamp_ms = batch_start_ms + round(sample_index × 1000 / sample_frequency_hz)
```

60 Hz 时，同一标靶相邻采样点约间隔 16～17 毫秒；4 个标靶完整一秒的数据约为 240 行。设备可能将数据拆成多个包，按每包实际采样数入库。

未上报的位移方向保存为 `NULL`，与数值 `0` 不同。SQLite REAL 保存数值而不保留末尾零，因此 `1.200` 可能显示为 `1.2`。
