# 架构设计文档（DESIGN）

## 1. 背景与工程目标

在纤维石膏板多层蒸汽烘道（Multi-Deck Steam Drying Tunnel）生产过程中，传感器按烘道温区（`ZONE-A` 至 `ZONE-D`）与板层（`deck_level` 1–12）高频回传干基湿份（`dry_basis_wetness`）和排湿风温（`exhaust_temp_c`）。产线边缘采集节点常因网络抖动、重传、微批切分、乱序到达、空层补零及断板脏数据导致下游聚合结果与调节阀控制量漂移。

本系统旨在用零第三方依赖的纯 Python 3.11 标准库实现：

1. **五态批不变归约**：逐条流式、任意微批大小、整批合算、随机乱序、多采集分片合并五种执行路径在所有区段统计量与阀门更新量上保持精确一致（最大绝对误差 `<= 1e-12`，定点整数累加状态下误差为 `0.0`）。
2. **高基线抗抵消与边界防护**：当传感器带高偏移基线（例如 `10^7 + 0.01`）或某温区呈零方差、全空层时，不发生灾难性抵消、除零或 `NaN`/`Inf` 传播。
3. **规则版本一致性传播与回滚隔离**：烘道工艺规则版本（`DryerRuleVersion`）经由 SQLite WAL 检查点库原子切换，自动隔离旧版本检查点与挂起的调节阀微批梯度。

## 2. 模块依赖有向无环图（DAG）

```text
deck_board_ingest ─────┬──► core_wetness_align
                       │
dryer_ckpt_store ──────┼──► tunnel_tier_reduce ──┬──► steam_valve_step
                       │                         │
                       ├─────────────────────────┴──► calcine_drift_guard
                       │
                       └──► batch_assembly ──►（复用 ingest / store / reduce / valve 契约）
                                                              │
               (all upstream modules) ────────────────────────┴──► board_batch_replay
                                                                          │
                                                    orchestrator ◄────────┘
                                                      │       │
                                                  http_api   cli
```

`batch_assembly` 是第 8 个独立子包，拥有逻辑批片段装配、启动恢复与样本保留预算；
它只依赖其他子包的公共外观（`types.py`/`api.py`/`__init__.py`），不被底层
领域模块反向依赖，DAG 无环。

约束原则：
- 任意子包只能导入其他子包的公共外观文件（`__init__.py`、`types.py`、`api.py`）。
- 禁止循环依赖，禁止创建全局工具杂物箱文件。

## 3. 核心数值与并发设计

### 3.1 `10**9` 微单位整数定点归约（`tunnel_tier_reduce`）

浮点加法不满足结合律，微批拆分或乱序会引入累计舍入漂移。本工程将每条活跃采样按规则版本固定锚点（`anchor_wetness_q = round(target_wetness_pct * 10**9)`）映射至 Python 任意精度整数微单位：

- 一阶偏移和：`sum_wet_dev_q += (wet_q - anchor_wet_q)`
- 二阶偏移平方和：`sum_wet_sq_q += (wet_q - anchor_wet_q) ** 2`
- 阀门梯度和：`sum_valve_grad_q += wet_dev_q - (temp_dev_q // 4)`

整数加减严格满足交换律、结合律与精确可逆性：
- 分片合并即逐字段整数相加；
- 迟到批次撤回即逐字段整数相减，撤回后状态与该批从未到达时逐位一致；
- 最终物化方差时采用 `Fraction(max(0, n * sum_sq - sum_dev^2), n^2 * 10^18)` 再转换为双精度浮点，彻底消除高基线抵消与负方差风险。

### 3.2 因果水位截断与零贡献掩码（`deck_board_ingest`）

- 接入阶段先按 `(zone_id, deck_level, event_ts, sample_id, shard_id)` 规范排序，再按 `sample_id` 去重，确保乱序重复包永远保留同一规范副本。
- 若启用 `watermark_ts`，所有 `event_ts > watermark_ts` 的未来窗口样本被隔离至 `quarantined_future_ids`，严禁泄漏到当前批统计量。
- 空层（`slot_mask == 0`）、停用槽（`slot_active == False`）、断板（`board_broken == True`）、缺失哨兵（`-999.0`、`-9999.0`、`None`）与非有限值统一赋权 `weight = 0.0`、`is_active = False`，在下游对齐、归约与过烧评估中均贡献零。

### 3.3 蒸汽调节阀微批累积与换版隔离（`steam_valve_step`）

- 微批阶段仅累积原始整数梯度和与活跃样本数，不提前做微批裁剪或提前步进；调用 `apply_step()` 时统一计算均值梯度、全局 L2 范数限幅与确定性学习率衰减，确保微批累积与整批步进结果完全一致。
- `switch_rule()` 切换或回滚工艺规则版本时，立即清空并隔离上一版本尚未提交的挂起梯度，避免旧规则残余梯度污染新规则阀门开度。

### 3.4 过烧漂移防上下溢归一权重（`calcine_drift_guard`）

- 计算各温区过烧风险分后，对活跃温区按 `temp_scale` 缩放并减去全局最大值再取指数，同时对极低偏移值（`< -700.0`）安全截断为 `0.0`，避免 `+1e5` 上溢和 `-1e5` 全下溢除零。
- 空温区权重恒为 `0.0` 且不进入分母。

### 3.5 SQLite WAL 检查点与乐观锁（`dryer_ckpt_store`）

- 持久化表包括 `dryer_rule_versions`、`deck_commits`（含 `commit_seq` 行序与 `valve_applied`）、`tier_checkpoints`，以及恢复体系的 `valve_checkpoints`、`batch_assemblies`、`batch_fragments`、`assembly_samples`；大整数定点累加值以十进制字符串保存于 `TEXT` 列，避免 SQLite 64 位有符号整数溢出。
- 所有写入事务显式执行 `BEGIN IMMEDIATE`，支持 `expected_lock_epoch` 乐观锁检查、`batch_key` 幂等重放、严格 CAS 撤回（`retract_commit_strict`）与精确撤回；旧库启动时自动 `ALTER TABLE` 迁移新列。

### 3.6 流式 O(N) 内存约束

- `TunnelTierReducer` 仅按 `(zone_id, deck_level)` 维护固定大小的整数状态桶，不保存全量历史明细数组，处理 N 条采样时内存占用保持线性受控。

### 3.7 阀位账本投影、重启恢复与撤批反事实（`batch_assembly` + `steam_valve_step`）

- 阀位不是独立易失状态，而是提交账本的纯投影：`rebuild_valve_controller(rule, folds)` 按 `deck_commits.rowid` 顺序对每个**未撤回且 `valve_applied=1`** 的逻辑批执行一次 `snapshot_from_deltas → accumulate_snapshot → apply_step`，精确复现开度、`step_index` 与衰减调度。
- `valve_checkpoints` 表保存控制器完整快照（开度、步号、挂起 zone 计数/整数梯度、单调 `valve_epoch`），启动时先载入，再以账本重放调和（账本优先，愈合“提交后、快照前崩溃”窗口），随后回写快照。文件库 + 持久卷是跨进程重启恢复的前提。
- 撤批采用“严格 CAS 事务回滚 tier delta + 整条阀轨迹重建”，而非对当前开度做反减：坏批之后批次的衰减步号在反事实世界中整体前移，只有重放能给出与“从未收到坏批”逐位一致的阀位。
- 并发撤回：编排器 `RLock` 串行化临界区，存储层 `retract_commit_strict()` 以 `UPDATE ... WHERE retracted=0` 行计数与可选 `expected_lock_epoch` 裁决，落败方抛 `RetractionConflictError`（HTTP 409）；存储层保留幂等 `retract_commit` 供重放/补偿使用。

### 3.8 乱序片段装配与分层样本保留（`batch_assembly`）

- 同一逻辑批的片段携带 `fragment_id/index/total`（或 `finalize`）进入 `batch_assemblies/batch_fragments/assembly_samples`：先按 `sample_id` 跨片段去重，再把各片段的定点 delta 以整数加法合并为规范 delta；索引集齐（或显式定稿）时只写一条 `deck_commits`、只触发一次阀步进。重传片段（同 `fragment_id`）与重叠样本（同 `sample_id` 主键）均幂等。
- 因此“乱序拆开送”与“整批送”走同一规范归约与同一阀步序列，浮点输出位级一致（测试断言 `max|Δ| == 0.0`）。已定稿批的迟到样本经 `allow_late_supplement` 进入 `<batch_key>#late-NNN` 补充账本，同样入账、可撤回。
- 原始样本保留分三档并显式预算：`delta_only`（默认，仅整数 delta 与 sample_id 索引，控汽热路径零 payload 落盘）、`bounded`（按 `max_raw_bytes/max_raw_samples/keep_finalized_batches` 淘汰最老 payload，保留 delta 与去重索引）、`full`（全量 JSON 供策略重放/审计）。关键取舍：精确撤批与阀位重建只依赖可逆整数 delta，不依赖原始样本；原始读数是审计/换掩码重放的可选项，故可用预算淘汰而不破坏控制不变量。
- 时延/内存防线：写入只在片段/批次边界以单事务批量 `executemany` + WAL `synchronous=NORMAL`；阀运算本身为 O(Z·D) 微秒级（64 样本/16 tier 实测约 11 µs/步），轨迹重建 O(批数·tier)（200 批约 18 ms，仅撤批时发生）；归约器与装配缓存不持有全量样本数组，4000 样本基准 traced 峰值约 0.9 MiB。实测三档 P95/磁盘/偏差见 [RECOVERY.md](RECOVERY.md) 第 6 节。

## 4. 二期演进预留钩子（Phase-2 Hooks）

在保持当前 v1 接口与测试完全稳定的前提下，架构为后续演进预留三处扩展边界：

1. **动态微批混排打包对齐（Dynamic Micro-Batch Packing）**：在 `deck_board_ingest.IngestPolicy` 中扩展 `pack_window_sec` 与 `max_pad_ratio`，允许将不同温区的异步短包按时间窗动态拼批并维持掩码零贡献与定点归约不变性。
2. **灰度双版本影子回滚隔离（Canary Shadow Rule Isolation）**：在 `dryer_ckpt_store` 与 `orchestrator.GypsumTunnelOrchestrator` 中支持同时挂载 `active_rule` 与 `shadow_rule` 两个并行检查点分区，在线比对阀门梯度差异并在超阈时一键回滚。
3. **自适应离群分片降权与增量对账快照（Adaptive Outlier Shard Downweighting & Incremental Reconciliation）**：在 `calcine_drift_guard` 与 `board_batch_replay` 之间引入分片级信誉权重因子与周期性增量对账快照表，实现对持续漂移采集节点的平滑降权与秒级断点对账。
