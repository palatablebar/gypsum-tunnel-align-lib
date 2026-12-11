> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# gypsum_tunnel_align — 纤维石膏板蒸汽烘道干基湿份批处理分片聚合与批不变对齐服务

基于纯 Python 3.11 标准库实现的纤维石膏板多层蒸汽烘道干基湿份批处理分片聚合服务。系统面向多层（Deck 1–12）多温区（ZONE-A 至 ZONE-D）蒸汽烘干产线，使用十亿分之一微单位整数定点（`10**9`）移位归约、因果水位截断、空层/断板掩码零贡献隔离、蒸汽调节阀微批梯度累积以及 SQLite WAL 乐观锁版本检查点库，保证逐条、微批、合批、乱序与分片五种执行路径输出完全一致。

在此基础上，系统提供面向现场可靠性的**重启恢复与撤批对齐闭环**（详见 [docs/RECOVERY.md](docs/RECOVERY.md)）：文件库重启后按提交账本逐位重建蒸汽阀开度与衰减步号、恢复未定稿片段的待算进度；同一逻辑批乱序分片/重传/重叠送达与整批送达的最终阀位位级一致（偏差 `0.0`）；坏批严格撤回（并发冲突返回 `409`）后整条阀轨迹按剩余活跃批次重放，阀位与“从未收过坏批”完全相同；原始样本按 `delta_only`/`bounded`/`full` 三档预算保留，精确撤批只依赖可逆整数 delta，落盘开销与内存/时延预算可由 `retention-bench` 实测验证。

## 本地快速启动与验证

项目零第三方依赖，仅需本地 Python 3.11+ 环境即可直接运行全量单元测试与命令行验证：

```bash
# 运行全部标准库单元测试（9 个测试模块、69 个用例：49 个基线 + 20 个恢复/装配/保留）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 如本地已安装 pytest，也可直接执行
pytest -q

# 运行合成多层烘道演示（输出五态最大偏差、隔离温区、水位截断数与检查点摘要）
PYTHONPATH=src python3 -m gypsum_tunnel_align.cli demo --seed 9909

# 运行流式 O(N) 吞吐、P95 延迟与 tracemalloc 峰值内存基准
PYTHONPATH=src python3 -m gypsum_tunnel_align.cli bench --items 800 --batches 8

# 运行五态批不变对拍、水位截断、幂等提交、迟到撤回与乐观锁换版故障回放
PYTHONPATH=src python3 -m gypsum_tunnel_align.cli fault-replay --seed 9909

# 运行重启恢复 / 乱序分片阀对齐 / 迟到片段 / 并发撤回冲突 / 保留预算七项演练
PYTHONPATH=src python3 -m gypsum_tunnel_align.cli recovery-drill --seed 9909

# 对拍 delta_only / bounded / full 三档样本保留的 P95 时延、内存、磁盘与阀偏差
PYTHONPATH=src python3 -m gypsum_tunnel_align.cli retention-bench --items 1200 --fragments 8

# 启动纯标准库 HTTP 服务（默认 0.0.0.0:8000；生产重启恢复请使用 --db 持久化文件路径）
PYTHONPATH=src python3 -m gypsum_tunnel_align.cli serve --host 127.0.0.1 --port 8000 --db /var/lib/gypsum/dryer.db
```

## 系统架构与七个独立领域模块

项目在 `src/gypsum_tunnel_align/` 下按严格有向无环图（DAG）拆分为 8 个独立子包，每个子包仅通过 `types.py`、`api.py` 与 `__init__.py` 对外暴露公共契约：

| 领域子包 | 职责边界 | 上游依赖 |
| --- | --- | --- |
| `deck_board_ingest` | 多层烘道板材湿份采样接入、因果事件水位截断、空层/断板/缺失哨兵掩码零贡献隔离与规范排序 | 无 |
| `dryer_ckpt_store` | SQLite WAL 版本与检查点库（`dryer_rule_versions`、`deck_commits`、`tier_checkpoints`、`valve_checkpoints`、`batch_assemblies`、`batch_fragments`、`assembly_samples`），`BEGIN IMMEDIATE` 乐观锁、幂等重放、严格 CAS 撤回与回滚隔离 | 无 |
| `core_wetness_align` | 高基线干基湿份与排湿风温移位中心化缩放、零方差温区保护与空层保护 | `deck_board_ingest`, `dryer_ckpt_store` |
| `tunnel_tier_reduce` | 基于 `10**9` 整数定点微单位的多层烘道区段分片归约、五态精确等价与迟到板批精确撤回 | `deck_board_ingest`, `dryer_ckpt_store` |
| `steam_valve_step` | 蒸汽调节阀开度微批梯度定点累积、全局 L2 范数限幅、衰减调度、换版隔离与**账本轨迹确定性重建** | `tunnel_tier_reduce`, `dryer_ckpt_store` |
| `calcine_drift_guard` | 板面过烧煅烧漂移监测、极端得分防上下溢移位归一权重与离群过烧温区隔离 | `tunnel_tier_reduce`, `dryer_ckpt_store` |
| `batch_assembly` | 同一逻辑批乱序片段持久化装配、跨片段去重、重启待算进度恢复、严格撤回阀位反事实编排支撑、三档样本保留与时延/内存预算基准 | `deck_board_ingest`, `dryer_ckpt_store`, `tunnel_tier_reduce`, `steam_valve_step` |
| `board_batch_replay` | 逐条/微批/合批/乱序/分片五态等价对拍验证、故障回放及 `tracemalloc` O(N) 性能基准 | `deck_board_ingest`, `dryer_ckpt_store`, `core_wetness_align`, `tunnel_tier_reduce`, `steam_valve_step`, `calcine_drift_guard` |

顶层 `orchestrator.py` 负责串联上述 8 个领域子包并将当前生效的 `DryerRuleVersion` 传播至 `core_wetness_align`、`tunnel_tier_reduce`、`steam_valve_step` 与 `calcine_drift_guard`；启动时执行账本-阀投影调和恢复，撤回后按活跃账本重建阀轨迹；`http_api.py` 与 `cli.py` 分别提供 HTTP 接入和命令行入口。

## HTTP 接口规范

服务监听 `8000` 端口，业务路径统一采用 `/api/v1/dryer/` 前缀：

- `GET /healthz`：健康检查，返回服务状态、当前生效规则版本与乐观锁纪元。
- `GET /routes`：列出全部可用路由与方法说明。
- `POST /api/v1/dryer/decks`：提交多层烘道湿份采样批次（支持 `batch_key` 幂等提交、`watermark_ts` 水位截断、`expected_lock_epoch` 乐观锁校验）；同一逻辑批可用 `fragment_id/fragment_index/fragment_total`（或嵌套 `fragment`、`finalize`）乱序分片送达，服务端持久化装配并在集齐后只做一次阀步进，与整批送阀位逐位一致；或通过 `action="retract"` 撤回指定已提交批次（同一批并发重叠撤回恰好一个成功、其余 `409`；顺序重复撤回幂等收敛，`"strict": true` 时重复也返回 `409`；撤回后阀位按剩余账本重建为“从未收过坏批”的状态，响应含 `valve_state`/`valve_rebuild`）。
- `GET /api/v1/dryer/state`：查询当前或指定 `rule_version` 的区段检查点汇总、调节阀累积状态、未定稿片段装配、启动恢复报告、保留策略与过烧隔离评估结果。
- `GET /api/v1/dryer/reconcile`：核对持久化提交账本与区段检查点的活跃记录数一致性，并附带当前规则版本下的五态对拍探针结果。
- `POST /api/v1/dryer/rollback`：在乐观锁保护下切换或回滚生效的烘道规则版本，隔离旧版本残余累积器并恢复该版本阀投影。
- `POST /api/v1/dryer/recover`：显式重跑启动恢复（账本阀投影调和 + 待恢复片段重载）。

### 重启恢复与样本保留取舍

现场故障语义、恢复协议、并发撤回协议、分片等价证明与 `delta_only/bounded/full`
三档保留的时延/内存/磁盘预算和实测数据，见 [docs/RECOVERY.md](docs/RECOVERY.md)；
接口字段与不变量编号见 [docs/SPEC.md](docs/SPEC.md) 第 2、4、6 节。
生产部署使用文件库并挂载持久卷（如 `serve --db /var/lib/gypsum/dryer.db`），
`:memory:` 库不跨进程存活。

## 设计文档

详细架构决策、数学不变量、重启恢复/撤批阀重建/乱序分片对齐/样本保留预算（含实测数据）请参阅 [docs/RECOVERY.md](docs/RECOVERY.md)；领域接口契约与不变量编号见 [docs/SPEC.md](docs/SPEC.md)；架构 DAG 与二期演进接口（动态微批混排对齐、灰度双版本影子回滚隔离、自适应离群分片降权与增量对账快照）请参阅 [docs/DESIGN.md](docs/DESIGN.md) 与 [docs/SPEC.md](docs/SPEC.md)。

## 容器化部署（可选）

如需以容器方式启动服务（宿主机端口 `18458` 映射到容器 `8000`）：

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18458/healthz
# 容器内运行恢复演练（镜像已包含全部新命令）
docker compose exec -T app python3 -m gypsum_tunnel_align.cli recovery-drill --seed 9909
docker compose down          # 命名卷 dryer-data 保留账本与阀恢复状态；down -v 才会删除
```

服务默认以 `/app/data/dryer.db`（WAL）启动并挂载命名卷 `dryer-data`，
容器重启后阀位与待算片段可自动恢复；本地裸机运行请显式传 `--db` 持久化路径。
