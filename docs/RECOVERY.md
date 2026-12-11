# 重启恢复、乱序分片对齐、撤批阀位重建与样本保留取舍（RECOVERY）

本文档对应任务中的四条现场故障与一条工程取舍：

1. 烘道重启后，蒸汽阀开度与“待算进度”丢失；
2. 坏批撤回后，阀门仍按撤回前的负荷供汽；
3. 同一批采样乱序拆开送与整批送，最终阀位必须一致；
4. 重启要恢复阀位与待算进度，迟到样本必须入账；并发撤回有冲突即拒绝，撤回后阀位等于“从未收过坏批”；
5. 全留样本便于撤批补算，但落盘拖慢多层控汽——必须在时延与内存预算内给出分层取舍。

实现位于新增的第 8 个领域子包 `gypsum_tunnel_align.batch_assembly`，并在
`dryer_ckpt_store`（持久化）、`steam_valve_step`（确定性重放）与
`orchestrator`（串联与并发边界）中落地。全部既有 49 个测试保持通过，
新增 20 个恢复/对齐/保留测试（合计 69 个，unittest 与 pytest 均全绿），
`recovery-drill` 七项检查全绿、阀位最大偏差为 `0.0`（定点整数重放，逐位一致而非近似）。

## 1. 核心结论：阀位是账本的纯投影，不是易失内存

基线实现中 `SteamValveController` 的开度、衰减步号与挂起梯度只在进程内存，
撤批也只回滚了 `tier_checkpoints`，阀门轨迹没有任何补偿路径。修复后确立一条
单一事实来源（single source of truth）：

> 任意时刻的权威阀位 = 按提交顺序重放所有**未撤回且参与阀步进**的逻辑批次；
> 每个逻辑批次恰好贡献一次“折叠整数梯度 + 一次 `apply_step()`”。

因此：

- **重启**：从 SQLite `deck_commits.deltas_json`（每批每 `(zone, deck)` 的精确
  `10**9` 整数 delta）重建 `SteamValveController`，开度、`step_index`（决定
  学习率衰减 `lr/(1+0.08·step)`）与限幅过程全部复现；`valve_checkpoints` 表
  另存一份完整控制器快照（含挂起梯度）作为快速恢复与纪元审计。
- **撤批**：在一个严格 CAS 事务中把该批置 `retracted=1`、回滚 tier delta，
  然后对剩余活跃批次**整条轨迹重建**，而不是对当前开度做一次代数反减。
  这一点至关重要：坏批若占据第 k 个步进，其后批次在“从未收到坏批”的世界里
  步进号整体前移，衰减学习率不同；代数反减无法复现这种步号位移，重建可以。
  重建结果与“只提交好批”的对照编排逐位相等（见
  `test_retract_shifts_decay_indices_of_later_batches`）。
- **分片/整批等价**：一个逻辑批的任意片段先在 `batch_assemblies` 中做
  跨请求 `sample_id` 去重与整数 delta 合并，最终只写**一条** `deck_commits`、
  只做**一次**阀步进。整数加减满足交换/结合律，合并顺序与片段到达顺序无关；
  因此乱序分片、重传片段、重叠样本与整批送达得到同一规范 delta、同一步号、
  同一浮点运算序列，最终阀位 `max|Δ| = 0.0`。

## 2. 持久化数据模型（SQLite WAL，新增四张表 + 两列迁移）

```text
valve_checkpoints(rule_version PK, step_index, micro_batches_folded,
                  openings_json, pending_counts_json, pending_grad_q_json,
                  valve_epoch, updated_at)
batch_assemblies(batch_key, rule_version, status[assembling|finalized|retracted],
                 fragment_total, fragment_count, sample_count, active_count,
                 watermark_ts, merged_deltas_json, assembly_digest,
                 retention_mode, raw_bytes, created_at, updated_at, finalized_at,
                 PK(batch_key, rule_version))
batch_fragments(fragment_id, batch_key, rule_version, fragment_index,
                sample_count, active_count, delta_json, received_at,
                PK(batch_key, rule_version, fragment_id),
                FK -> batch_assemblies)
assembly_samples(batch_key, rule_version, sample_id, fragment_id, zone_id,
                 deck_level, event_ts, payload_json, payload_bytes, retained,
                 ingested_active, received_at,
                 PK(batch_key, rule_version, sample_id),
                 FK -> batch_assemblies)
```

`deck_commits` 在线迁移增加 `commit_seq`（按 `rowid` 回填，保证提交顺序）与
`valve_applied`（记录该提交是否驱动了阀步进；`apply_valve_step=False` 的提交
不进入阀轨迹重放）。所有大整数以十进制 TEXT/JSON 字符串保存，不经过 SQLite
64 位整数。旧库由 `PRAGMA table_info` + `ALTER TABLE` 自动迁移，无需手工脚本。

写入纪律：所有写事务 `BEGIN IMMEDIATE`；WAL + `synchronous=NORMAL`；
片段原始样本用 `executemany` 单事务批量插入；`assembly_samples` 以
`(batch_key, rule_version, sample_id)` 为主键 `INSERT OR IGNORE`，
`batch_fragments` 以 `fragment_id` 为主键，天然吸收重传。

## 3. 重启恢复协议（`GypsumTunnelOrchestrator(..., auto_recover=True)`）

构造新编排器（同一文件库路径）时按序执行：

1. 打开/迁移 SQLite，注册默认规则版本；
2. `BatchAssemblyService.recover()` 加载所有 `status='assembling'` 的
   `batch_assemblies` 及其片段行，恢复“待算进度”（已收片段索引、片段 id、
   去重样本数、合并后的整数 delta、摘要）；
3. 读取 `valve_checkpoints`（若存在）；
4. 取当前生效规则的全部 `commit_folds`（`ORDER BY rowid`），过滤
   `retracted=0 AND valve_applied=1`，用 `rebuild_valve_controller()`
   重放得到权威阀轨迹；有账本折叠时账本为准（可愈合“提交后、快照前崩溃”的
   窗口），无折叠时回退到检查点快照 `restore_state()`；
5. 把调和后的控制器状态写回 `valve_checkpoints`（`valve_epoch` 单调 +1），
   恢复报告挂在 `GET /state` 的 `recovery` 字段与 `POST /api/v1/dryer/recover`。

验证场景（`tests/test_batch_recovery.py::TestRestartWithPendingFragments` 与
`recovery-drill` 第 2–4 项）：先提交一个整批（阀步进 1 次），再把第二个逻辑批
的 4 个片段中的第 2、0 片落盘后 `close()`；新进程恢复的开度与步号与关闭前
`Δ=0`，待算装配恢复为 2 个片段；重启后以乱序补发第 1、3 片（最后一片触发
一次性定稿），最终阀位与“同库参考编排器先整批提交 base、再整批提交 target”
逐位相等。

> 部署含义：要跨重启恢复必须使用文件库（`serve --db /var/lib/.../dryer.db`），
> `:memory:` 库的生命周期等于单个进程；容器化部署需把 DB 文件挂到持久卷
> （compose 示例当前未挂卷，生产需补 volume）。WAL 模式下 `-wal/-shm` 与
> 主库同目录，备份应使用 `VACUUM INTO` 或 SQLite 备份 API，不要只拷主文件。

## 4. 乱序拆开送与整批送的等价契约（沿用 `/api/v1/dryer/decks`）

### 4.1 请求字段（全部可选，向后兼容）

```json
{
  "batch_key": "LINE-3-BATCH-20261211-01",
  "samples": [ ... ],
  "watermark_ts": 1700000240,
  "expected_lock_epoch": 7,
  "fragment_id": "edge-node-7#part-3",
  "fragment_index": 3,
  "fragment_total": 6,
  "finalize": false,
  "allow_late_supplement": false,
  "retention_mode": "delta_only"
}
```

- 不带任何片段字段 = 既有整批提交，行为与旧版完全一致（一个 commit、一次步进）。
- 带 `fragment_index`/`fragment_total`：片段落盘合并；当
  `0..total-1` 索引齐全（或显式 `"finalize": true`）时自动定稿：
  `finalize_assembly()` 写**一条** `deck_commits`，编排器对规范合并快照
  `accumulate_snapshot + apply_step` 一次，并持久化阀检查点。
- 兼容别名：`part_id/chunk_id`、`part_index/chunk_index/index`、
  `part_total/chunk_total/total_parts`、`is_final/last`，以及嵌套
  `"fragment": {"id","index","total"}`；`group_key/logical_batch_key`
  支持“每片不同 `batch_key` 但同属一个逻辑组”的采集侧命名。
- 片段重传（相同 `fragment_id`）返回 `retransmitted` 确认，不重复折叠；
  跨片段相同 `sample_id` 在折叠前剔除；片段内重复由接入器规范排序去重。
- 已定稿批次收到新片段且未开 `allow_late_supplement` → `BatchStateConflictError`
  → HTTP `409`；显式允许时，新样本以确定性补充账本名
  `<batch_key>#late-001` 入账并产生一次规范阀步进（迟到样本也得入账，
  且同样可被精确撤回）。对开放装配的迟到片段则直接并入待算进度。

### 4.2 为什么阀位逐位一致

整批路径与分片路径最终都构造同一个 `TierReductionSnapshot`：锚点来自同一
`DryerRuleVersion`，每条活跃样本映射为 `10**9` 微单位整数
`w_dev = round(wet*1e9) - anchor_wet_q`、`t_dev` 同理、
`v_grad = w_dev - t_dev//4`；片段 delta 合并只是整数相加。阀控制器按 zone
聚合 `Σ active_count` 与 `Σ sum_valve_grad_q`，均值用
`Fraction(grad_q, n*10**9)` 精确转 double，L2 限幅与衰减 LR 均为确定性运算，
zone 按排序迭代。两条路径的整数状态、步号（该逻辑批在各自对照运行中均为
第 0/同序步）完全相同，因此浮点输出位级一致——测试断言 `delta == 0.0`。

## 5. 并发撤回与阀位反事实

- 进程内：编排器用一把可重入 `threading.RLock` 把“阀轨迹重建 + 检查点落盘”
  与提交/查询串行化；另有**按 `batch_key` 的非阻塞撤回认领锁**
  （`_retract_claims`）：两个线程/请求对同一批的撤回在时间上重叠时，
  落败方 `acquire(blocking=False)` 失败，立即抛 `RetractionConflictError`
  （HTTP `409`），实测两线程 + Barrier 的结果恒为 `["ok","conflict"]`
  （`recovery-drill` 第 5 项、`test_concurrent_retractions_have_exactly_one_winner`
  与 `test_http_concurrent_retract_race_has_one_200_and_one_409`）。
  不同批次的撤回使用各自认领锁，互不阻塞。
- 顺序重复撤回保持基线的幂等收敛语义：默认 `strict=False` 走存储层幂等
  `retract_commit()`，第二次调用返回 `already_retracted=True`，并仍执行一次
  阀轨迹重建使投影收敛；需要“重复即冲突”的硬 CAS 语义时传
  `strict=True`（HTTP 体 `"strict": true`），由
  `retract_commit_strict()` 的 `UPDATE ... WHERE retracted=0` 行计数裁决，
  已撤回/竞争失败抛 `RetractionConflictError`。`expected_lock_epoch`
  在两种模式下都会校验规则纪元，过期返回 `OptimisticLockError`（409）。
- 跨进程/多实例：SQLite 写锁把 `BEGIN IMMEDIATE` 串行化；配合
  `strict=True` 的 CAS，落败方在事务内看到 `retracted=1` 后得到冲突；
  默认幂等模式下跨进程重复撤回收敛为 `already_retracted`。客户端遇到 409
  应视为“该批已撤回/状态已变”，用 `GET /state` 或 `GET /reconcile`
  重新对齐，而不是盲目重试。
- 存储层保留旧的幂等 `retract_commit()`（既有
  `test_retract_commit_restores_exact_prior_checkpoint_digest` 不变）；
  控制面默认“并发拒绝、顺序幂等”，并提供严格 CAS 开关。
- 撤回成功的响应与 `GET /state` 都携带重建后的 `valve_state` 与
  `valve_rebuild`（重放提交数、`step_index`、开度、`valve_epoch`），
  可直接用于核对“与从未收过坏批一致”。

## 6. 全留样本 vs 落盘时延/内存：分层保留策略与预算

### 6.1 为什么撤批补算并不要求把原始样本留在热路径上

精确撤回与阀位反事实只依赖 `deck_commits.deltas_json` 中每批每 tier 的
可逆整数 delta（逐字段相减即恢复，已有不变量 6），以及按行序的提交账本。
原始样本的不可替代用途只有三类：

1. 用**不同的**水位/掩码/哨兵策略重新接入（策略变更后的补算）；
2. 样本级审计、争议追溯与质量分析；
3. 采集侧去重索引（跨片段 `sample_id`）。

因此把“控汽必需状态”（整数 delta + 阀投影，O(Z·D) 桶）与
“审计原始读数”（N 条 JSON）解耦，是守住时延与内存的关键取舍。

### 6.2 三档策略（`SampleRetentionPolicy`）

| 模式 | 原始 payload | sample_id 索引 | 适用场景 | 撤批/阀重建 | 落盘放大 |
| --- | --- | --- | --- | --- | --- |
| `delta_only`（默认） | 不写 | 写（去重必需） | 常态多层控汽主路径 | 完全精确（靠 delta） | 最小：仅 delta/片段元数据 |
| `bounded`（推荐审计档） | 仅在预算内保留：最新 `keep_finalized_batches=64` 个定稿批 + `max_raw_samples=200_000` + `max_raw_bytes=64 MiB`；超预算按最老定稿批淘汰 payload（置 NULL，保留索引与 delta） | 全量 | 日常运行 + 短期审计/补算 | 完全精确；被淘汰批不能重跑新掩码，但撤批/阀位不受影响 | 有硬上限 |
| `full` | 每样本一行 JSON | 全量 | 换型、质检、故障复盘时段临时开启 | 完全精确且可任意重放 | ≈ 每样本 0.27–0.3 KB（实测），随 N 线性增长 |

预算执行点：每个片段落盘后与每次定稿后调用 `enforce_budget()`；
`bounded` 先按批次窗口淘汰，再按全局条数/字节上限逐批淘汰最老 payload，
淘汰动作只改 `assembly_samples.payload_json` 与 `raw_bytes`，
**绝不删除 delta 与 sample_id 主键**。策略可在编排器构造时固定
（`GypsumTunnelOrchestrator(..., retention_policy=SampleRetentionPolicy.bounded())`），
也可在单个请求用 `"retention_mode": "full"` 临时覆盖。

### 6.3 实测预算证据（本机 Python 3.11.2 / 纯标准库 / SQLite WAL，种子 9909）

`python3 -m gypsum_tunnel_align.cli retention-bench --items 1200 --fragments 8`
（每片段 150 条；计时包裹整个片段提交，含接入/归约/SQLite，且 tracemalloc 开启）：

| 模式 | 片段提交 P95 | 总耗时 | 库文件 | 峰值 traced 内存 | 保留 payload | 分片-整批阀偏差 |
| --- | --- | --- | --- | --- | --- | --- |
| delta_only | 13.86 ms | 94 ms | 0.41 MB | 390 KiB | 0 B | 0.0 |
| bounded（基准故意用 16 KiB 上限/保留 0 批以演示淘汰） | 20.81 ms | 134 ms | 0.77 MB | 440 KiB | 0 B（已淘汰） | 0.0 |
| full | 19.30 ms | 131 ms | 0.77 MB | 334 KiB | 326,965 B / 1200 行 | 0.0 |

`--items 4000 --fragments 32 --seed 7`：P95 14.1 / 29.1 / 24.7 ms，
full 保留 1.07 MB payload，峰值 traced 内存约 0.9 MiB，三模式阀偏差均为 0。

控制运算本身的成本（脱离落盘）：

- 单批 64 样本 / 16 个 tier / 4 温区的 `accumulate + apply_step`：约 **11 µs**；
- 从 200 个提交重建整条阀轨迹：约 **18 ms**（每次撤批最多一次，算子为
  O(活跃批数 × tier 数) 的整数加法；产线批数通常为几十量级，亚毫秒级）；
- 流式归约基准 `bench --items 800 --batches 8`：约 2.6 万样本/秒，
  批次 P95 3.99 ms，tracemalloc 峰值 156 KiB，每样本约 200 B 摊薄。

> 绝对毫秒数随机器/磁盘变化，应以现场 `retention-bench` 复测为准；
> 但结构性结论不变：**阀控制算术是微秒级、状态桶 O(Z·D)（Z≤4、D≤12），
> 时延成本主要在接入校验与批量落盘；用 delta_only/bounded 把落盘挡在预算内，
> 即可同时守住 P95 时延与内存/磁盘预算。**

### 6.4 现场取舍规则（建议写入运行规程）

1. 常态：服务以 `delta_only` 或默认 `bounded`（64 MiB / 64 批窗口）运行；
   控制路径 P95 预算建议 ≤ 25 ms/片段（配置项 `latency_budget_ms`，
   基准报告会给出 `latency_within_budget`），进程内存预算建议 ≤ 256 MiB
   （`memory_budget_kib`，归约器本身仅数十个整数桶）。
2. 换规则版本、调掩码/水位、怀疑传感器坏批时：临时对相关批次用 `full`
   或对该时段开启全留，复盘结束切回 `bounded`；不要让 `full` 长期无界运行。
3. 采集侧已经按批切片时，优先用 `fragment_id/index/total` 而不是每片一个
   独立 `batch_key`：后者在语义上是多个独立批次，会产生多个阀步进与衰减步号，
   不可能与整批同阀位（这正是“拆开送”必须走逻辑批装配的原因）。
4. 高吞吐边缘节点：片段大小按“单事务批量插入 + P95 预算”反推
   （实测每片 100–150 条在沙箱 P95 14–29 ms）；必要时把原始样本写到
   独立审计库/对象存储，主控库只留 delta（即 `delta_only` + 外置审计流）。
5. 多实例部署：SQLite 单写者模型下不要多进程共写同一个 DB 文件；
   横向扩展时控制面单实例 + 只读副本，或把存储契约（幂等键、CAS 撤回、
   行序 seq）平移到 C/Postgres，阀重建逻辑与本模块不变。

## 7. 一键自证

```bash
# 七项恢复/对齐/并发/保留检查，全部通过且关键偏差为 0
PYTHONPATH=src python3 -m gypsum_tunnel_align.cli recovery-drill --seed 9909

# 三档保留策略的时延/内存/磁盘/阀对齐对拍
PYTHONPATH=src python3 -m gypsum_tunnel_align.cli retention-bench --items 1200 --fragments 8

# 全量 68 个单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

`recovery-drill` 的七项检查：

1. `split_out_of_order_matches_whole_valve`（乱序 5 片 + 重传，Δ=0）；
2. `restart_restores_valve_openings_and_step`（文件库重启，开度/步号 Δ=0）；
3. `restart_recovers_pending_fragment_progress`（2/4 片段待算进度恢复）；
4. `late_fragments_booked_after_restart_match_whole`（重启后迟到片段补齐，Δ=0）；
5. `concurrent_retract_conflict_rejected`（两线程并发撤回，一胜一 409）；
6. `retracted_valve_matches_never_received_bad`（重建阀位=好批反事实，
   且 tier 摘要恢复到好批提交后原值）；
7. `retention_modes_keep_parity_and_budgets`（三档策略阀对齐 + 预算成立）。

## 8. 接口与运维变更清单

- 新增 HTTP：`POST /api/v1/dryer/recover`；`POST /api/v1/dryer/decks`
  请求体新增片段/保留/迟到/严格撤回字段；撤回响应新增 `valve_state`、
  `valve_rebuild`；`GET /state` 新增 `assemblies`、`recovery`、
  `retention_policy`。
- 新增 CLI：`recovery-drill`（别名 `recovery`）、`retention-bench`。
- 新增子包：`gypsum_tunnel_align.batch_assembly`（`types.py` 契约与
  `SampleRetentionPolicy`、`api.py` 装配服务/基准/演练）。
- 错误映射：`RetractionConflictError` / `BatchStateConflictError` 均为
  `OptimisticLockError` 子类，HTTP 统一 `409`；片段拓扑非法为
  `BatchAssemblyError(ValueError)` → `400`。
- 容器：`Dockerfile` 无需改动即可运行新命令；`docker-compose.yml` 生产
  部署需为 `/app/data`（或 `--db` 路径）挂载持久卷，否则容器重建等同重启丢库
  （内存阀投影虽可由账本重建，但 `:memory:`/临时层中的账本本身不持久）。
