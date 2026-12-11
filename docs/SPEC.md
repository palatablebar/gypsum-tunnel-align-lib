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
8. **重启阀位恢复不变量**：使用文件库时，关闭编排器后以同一路径新建编排器，`valve_state.openings_pct` 与 `step_index` 必须与关闭前逐位相等（由 `deck_commits` 行序账本重放 + `valve_checkpoints` 快照调和恢复）；`status='assembling'` 的逻辑批片段进度必须被恢复并可继续补齐。
9. **分片-整批阀位等价不变量**：同一逻辑批（相同 `batch_key`、相同样本集合、相同规则与水位）以任意片段切分、任意到达顺序（含相同 `fragment_id` 重传与跨片段重复 `sample_id`）经 `/api/v1/dryer/decks` 装配定稿后，与一次性整批提交的最终各温区阀位最大绝对差必须为 `0.0`（定点整数合并 + 每逻辑批恰好一次步进）。
10. **撤批阀反事实不变量**：撤回成功后，由全部未撤回提交重建的阀轨迹（开度、步号、衰减学习率）必须等于“该坏批从未被提交”的对照编排结果，浮点最大差 `0.0`；同一批的并发重叠撤回必须恰好一个成功、其余收到 `RetractionConflictError`（HTTP `409`）且不得产生第二次阀轨迹变更；默认模式下顺序重复撤回幂等收敛，`strict=true` 下顺序重复也返回冲突。
11. **保留预算不变量**：`delta_only` 模式不得写入原始 `payload_json`；`bounded` 模式淘汰后 `assembly_samples` 中 `retained=1` 的字节数不得超过 `max_raw_bytes`、行数不得超过 `max_raw_samples`，且保留的整数 delta 仍足以精确撤回与重建阀位；任何保留模式下分片/整批阀偏差均为 `0.0`。

## 3. CLI 命令规范

- `python3 -m gypsum_tunnel_align.cli demo [--seed 9909] [--db :memory:]`
- `python3 -m gypsum_tunnel_align.cli bench [--items 800] [--batches 8] [--seed 9909]`
- `python3 -m gypsum_tunnel_align.cli fault-replay [--seed 9909]`（别名：`fuzz`）
- `python3 -m gypsum_tunnel_align.cli recovery-drill [--seed 9909]`（别名：`recovery`）：重启恢复、乱序分片阀等价、迟到片段、并发撤回冲突与保留预算七项演练
- `python3 -m gypsum_tunnel_align.cli retention-bench [--items 1200] [--fragments 8] [--seed 9909]`：三档样本保留策略的 P95 时延、内存、磁盘与阀对齐对拍
- `python3 -m gypsum_tunnel_align.cli serve [--host 0.0.0.0] [--port 8000] [--db :memory:]`

## 4. HTTP 接口契约

- `GET /healthz` -> `200 OK`
- `GET /routes` -> `200 OK`
- `POST /api/v1/dryer/decks` -> `200 OK` / `400 Bad Request` / `409 Conflict`
- `GET /api/v1/dryer/state[?rule_version=...]` -> `200 OK`（含 `valve_state`、`assemblies`、`recovery`、`retention_policy`）
- `GET /api/v1/dryer/reconcile[?rule_version=...]` -> `200 OK`
- `POST /api/v1/dryer/rollback` -> `200 OK` / `400 Bad Request` / `404 Not Found` / `409 Conflict`
- `POST /api/v1/dryer/recover` -> `200 OK`：按账本重建阀投影并重载待恢复装配
- 未知路径 -> `404 Not Found`

`POST /api/v1/dryer/decks` 的提交体在既有字段上追加（全部可选、向后兼容）：

| 字段 | 含义 |
| --- | --- |
| `action="retract"` | 撤回；支持 `expected_lock_epoch` 乐观校验。默认并发重叠撤回由按批认领锁拒绝（`409`），顺序重复撤回幂等返回 `retract.already_retracted=true` 并重建阀投影；`"strict": true` 改用存储 CAS，重复/竞争撤回一律 `409` |
| `fragment_id` / `part_id` / `chunk_id` | 片段稳定标识；相同 id 的重传幂等 |
| `fragment_index` / `part_index` / `index` | 片段序号（从 0 起） |
| `fragment_total` / `part_total` / `total_parts` | 声明的片段总数；索引集齐自动定稿 |
| `finalize` / `is_final` / `last` | 显式定稿（即使拓扑未齐） |
| `allow_late_supplement` / `late` | 已定稿批次收到新样本时，以 `<batch_key>#late-NNN` 补充账本名入账 |
| `retention_mode` | 单次覆盖 `delta_only` / `bounded` / `full` |
| `group_key` / `logical_batch_key` | 每片使用不同 `batch_key` 时指定共享逻辑批键 |
| `fragment` | 嵌套对象 `{id, index, total, finalize}`，与上述扁平字段等价 |

片段未集齐时响应 `"status": "fragment_accepted"` 且不含 `valve_step`；定稿响应
`"status": "batch_finalized"`，结构与整批提交一致（含 `commit`、`valve_step`、
`valve_state`、`tiers`、`calcine_drift`、`assembly`）。撤回响应额外包含
`valve_state` 与 `valve_rebuild`（`replayed_active_commits`、`step_index`、
`openings_pct`、`valve_epoch`）。

## 5. 二期扩展契约预留

1. **混排微批打包契约**：后续版本可在 `POST /api/v1/dryer/decks` 请求体增加可选字段 `packing_window_sec` 与 `allow_mixed_zones`，保持向后兼容。
2. **影子版本对账契约**：后续版本可在 `GET /api/v1/dryer/reconcile` 返回体中增加 `shadow_rule_diff` 块用于灰度版本双轨对比。
3. **分片降权与增量快照契约**：后续版本可在 `tier_checkpoints` 旁增加 `shard_reliability_weights` 表与增量对账游标，不破坏既有三表结构。

## 6. 重启恢复与批装配契约（已实现，详见 [RECOVERY.md](RECOVERY.md)）

- 新增第 8 个领域子包 `gypsum_tunnel_align.batch_assembly`：`SampleRetentionPolicy`
  （`delta_only` / `bounded` / `full`，含 `max_raw_samples`、`max_raw_bytes`、
  `keep_finalized_batches`、`latency_budget_ms`、`memory_budget_kib`）、
  `BatchAssemblyService`（片段暂存、跨片段去重、规范 delta 合并、定稿、预算淘汰、
  启动恢复）、`run_recovery_drill()` 与 `run_retention_benchmark()`。
- `dryer_ckpt_store` 新增 `valve_checkpoints`、`batch_assemblies`、
  `batch_fragments`、`assembly_samples` 四表与 `deck_commits.commit_seq`、
  `deck_commits.valve_applied` 列（旧库自动迁移）；新增
  `retract_commit_strict()`（CAS 冲突 → `RetractionConflictError`）、
  `save/load_valve_checkpoint()`、装配/样本仓储与 `list_commit_folds()`。
- `steam_valve_step` 新增 `rebuild_valve_controller()` 与
  `SteamValveController.restore_state()`；`tunnel_tier_reduce` 新增
  `snapshot_from_deltas()` / `accumulator_from_delta()`。
- 数值与并发不变量见第 2 节第 8–11 条；取舍论证与实测预算见
  [docs/RECOVERY.md](RECOVERY.md) 第 6 节。
