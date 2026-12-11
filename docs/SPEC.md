# 领域规范与接口契约（SPEC）

## 1. 数据模型与校验规则

### 1.1 输入板材采样（`BoardMoistureSample`）

| 字段 | 类型 | 约束说明 |
| --- | --- | --- |
| `sample_id` | `str` | 非空唯一采样编号，批内规范排序后按此去重 |
| `zone_id` | `str` | 非空烘道温区标识（如 `ZONE-A` 至 `ZONE-D`） |
| `deck_level` | `int` | 烘道板层编号，默认范围 `[1, 12]` |
| `event_ts` | `int` | 非负事件时间戳（秒），用于因果水位截断 |
| `dry_basis_wetness` | `float \| None` | 干基湿份读数；`None`、非有限值或命中哨兵将被掩码隔离 |
| `exhaust_temp_c` | `float \| None` | 排湿风温读数（摄氏度）；无效值同上掩码隔离 |
| `steam_pressure_kpa` | `float` | 蒸汽压力（默认 `420.0`） |
| `slot_active` | `bool` | 槽位是否启用，`False` 时权重置 `0.0` |
| `board_broken` | `bool` | 是否断板，`True` 时权重置 `0.0` |
| `slot_mask` | `int` | `0` 表示空层填充占位，权重置 `0.0` |
| `shard_id` | `str` | 采集分片标识（默认 `shard-0`） |

### 1.2 工艺规则版本（`DryerRuleVersion`）

| 字段 | 说明 | 默认 v1 值 | 默认 v2 值 |
| --- | --- | --- | --- |
| `rule_version` | 唯一规则版本名 | `v1.0-std-gypsum` | `v2.0-high-density` |
| `target_wetness_pct` | 目标干基湿份锚点 | `12.5` | `10.8` |
| `max_exhaust_temp_c` | 排湿风温过烧上限 | `175.0` | `168.0` |
| `valve_step_lr` | 蒸汽调节阀基础步长 | `0.05` | `0.035` |
| `drift_temp_scale` | 过烧风险归一温度尺度 | `4.0` | `3.0` |
| `max_grad_norm` | 阀门梯度全局 L2 限幅阈值 | `2.5` | `1.8` |

## 2. 数值与一致性不变量

1. **五态批不变不变量**：对同一批含有效记录与掩码记录的输入样本，逐条流式、微批、整批、乱序、多分片合并五种路径生成的区段汇总均值、方差、阀门梯度和 SHA-256 摘要必须一致，数值最大绝对差 `<= 1e-12`。
2. **掩码零贡献不变量**：向任意批次追加任意数量的空层（`slot_mask=0`）、断板（`board_broken=True`）、停用槽或哨兵样本，有效区段均值、方差与摘要偏差严格为 `0.0`。
3. **高基线方差不变量**：对序列 `[B + d_i]`（`B = 10^7`）与 `[d_i]`，中心化方差绝对误差必须 `<= 1e-12`。
4. **因果水位不变量**：当 `watermark_ts` 设定时，`event_ts > watermark_ts` 的记录一律进入隔离名单，对当期统计量和检查点零影响。
5. **极端风险分归一不变量**：输入得分跨度达到 `[-1e5, +1e5]` 时，活跃温区归一权重全部有限且总和为 `1.0 ± 1e-12`，空温区权重恒为 `0.0`。
6. **幂等提交与精确撤回不变量**：重复提交相同 `(batch_key, rule_version)` 不改变检查点摘要；提交批次 B 后再撤回 B，检查点摘要必须恢复至提交 B 之前的原值。
7. **乐观锁与回滚隔离不变量**：使用过期 `expected_lock_epoch` 触发提交或版本切换必须返回 `OptimisticLockError`（HTTP `409`）；切换并回滚规则版本后，目标版本检查点与阀门累积器不受其他版本写入污染。

## 3. CLI 命令规范

- `python3 -m gypsum_tunnel_align.cli demo [--seed 9909] [--db :memory:]`
- `python3 -m gypsum_tunnel_align.cli bench [--items 800] [--batches 8] [--seed 9909]`
- `python3 -m gypsum_tunnel_align.cli fault-replay [--seed 9909]`（别名：`fuzz`）
- `python3 -m gypsum_tunnel_align.cli serve [--host 0.0.0.0] [--port 8000] [--db :memory:]`

## 4. HTTP 接口契约

- `GET /healthz` -> `200 OK`
- `GET /routes` -> `200 OK`
- `POST /api/v1/dryer/decks` -> `200 OK` / `400 Bad Request` / `409 Conflict`
- `GET /api/v1/dryer/state[?rule_version=...]` -> `200 OK`
- `GET /api/v1/dryer/reconcile[?rule_version=...]` -> `200 OK`
- `POST /api/v1/dryer/rollback` -> `200 OK` / `400 Bad Request` / `404 Not Found` / `409 Conflict`
- 未知路径 -> `404 Not Found`

## 5. 二期扩展契约预留

1. **混排微批打包契约**：后续版本可在 `POST /api/v1/dryer/decks` 请求体增加可选字段 `packing_window_sec` 与 `allow_mixed_zones`，保持向后兼容。
2. **影子版本对账契约**：后续版本可在 `GET /api/v1/dryer/reconcile` 返回体中增加 `shadow_rule_diff` 块用于灰度版本双轨对比。
3. **分片降权与增量快照契约**：后续版本可在 `tier_checkpoints` 旁增加 `shard_reliability_weights` 表与增量对账游标，不破坏既有三表结构。
