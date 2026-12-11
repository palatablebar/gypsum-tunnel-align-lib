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
                       └─────────────────────────┴──► calcine_drift_guard
                                                              │
               (all 6 upstream modules) ──────────────────────┴──► board_batch_replay
                                                                          │
                                                    orchestrator ◄────────┘
                                                      │       │
                                                  http_api   cli
```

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

- 持久化表包括 `dryer_rule_versions`、`deck_commits` 与 `tier_checkpoints`，大整数定点累加值以十进制字符串保存于 `TEXT` 列，避免 SQLite 64 位有符号整数溢出。
- 所有写入事务显式执行 `BEGIN IMMEDIATE`，支持 `expected_lock_epoch` 乐观锁检查、`batch_key` 幂等重放与精确撤回。

### 3.6 流式 O(N) 内存约束

- `TunnelTierReducer` 仅按 `(zone_id, deck_level)` 维护固定大小的整数状态桶，不保存全量历史明细数组，处理 N 条采样时内存占用保持线性受控。

## 4. 二期演进预留钩子（Phase-2 Hooks）

在保持当前 v1 接口与测试完全稳定的前提下，架构为后续演进预留三处扩展边界：

1. **动态微批混排打包对齐（Dynamic Micro-Batch Packing）**：在 `deck_board_ingest.IngestPolicy` 中扩展 `pack_window_sec` 与 `max_pad_ratio`，允许将不同温区的异步短包按时间窗动态拼批并维持掩码零贡献与定点归约不变性。
2. **灰度双版本影子回滚隔离（Canary Shadow Rule Isolation）**：在 `dryer_ckpt_store` 与 `orchestrator.GypsumTunnelOrchestrator` 中支持同时挂载 `active_rule` 与 `shadow_rule` 两个并行检查点分区，在线比对阀门梯度差异并在超阈时一键回滚。
3. **自适应离群分片降权与增量对账快照（Adaptive Outlier Shard Downweighting & Incremental Reconciliation）**：在 `calcine_drift_guard` 与 `board_batch_replay` 之间引入分片级信誉权重因子与周期性增量对账快照表，实现对持续漂移采集节点的平滑降权与秒级断点对账。
