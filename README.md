> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 热镀锌气刀锌层附着量批处理分片聚合与重排等价（`galv_knife_reduce`）

面向连续热镀锌生产线（CGL）气刀测厚与锌层附着量在线分析场景的纯 Python 3.11 标准库后端工程。系统接收来自多区段 XRF 镀层测厚仪与气刀风压传感器的钢卷采样批，通过因果水位截断、焊缝与填充掩码隔离、高基线中心化对齐、双精度补偿分片归约与边部锌渣异常筛选，确保逐条、微批、合批、乱序、多分片及掩码填充五种执行形态下计算结果保持严格数值一致；并在分片归约之上提供**拆批整批等价的气刀偏置对账**、**迟到批次的系统侧调机时机决策与回执依据**、**SQLite WAL 持久化的策略版本/分片幂等键/撤回流水/调机回执**，保证服务重启或策略回滚后撤回不合格批次仍能把偏置纠正到“只报有效批次”的等价结果，重试不重复处置，废版不混入有效审计。

## 本地运行与测试（零第三方依赖）

本工程仅依赖 Python 3.11 标准库，无需安装任何第三方包即可直接运行全量单元测试与命令行诊断：

```bash
# 运行全部 10 个独立测试模块（标准库 unittest，含拆批等价/重启撤回/调机时机验收）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 如本地已安装 pytest，也可直接运行
pytest -q
```

常用命令行子命令：

```bash
# 1. 运行合成热镀锌产线全链路诊断与五态数值等价验证
PYTHONPATH=src python3 -m galv_knife_reduce.cli demo

# 2. 运行吞吐、P95 时延与 tracemalloc O(N) 线性内存基准
PYTHONPATH=src python3 -m galv_knife_reduce.cli bench --items 480 --batches 10

# 3. 运行五态对拍、乐观锁冲突、幂等重放、迟到分片撤回与策略回滚演练
PYTHONPATH=src python3 -m galv_knife_reduce.cli fault-replay

# 4. 运行拆批整批等价、并发乱序、重启后撤回、回滚隔离、重试幂等、
#    废版审计隔离与调机时机回执依据的 11 项端到端验收演练
PYTHONPATH=src python3 -m galv_knife_reduce.cli drill

# 5. 启动本地标准库 HTTP API 服务（默认 127.0.0.1:8000）
PYTHONPATH=src python3 -m galv_knife_reduce.cli serve --host 127.0.0.1 --port 8000
```

## 系统架构与八个独立业务子包

工程在 `src/galv_knife_reduce/` 下按严格有向无环图（DAG）拆分八个职责独立的业务子包，每个子包均通过 `dto.py`、`facade.py` 与 `__init__.py` 暴露稳定公共门面，跨子包禁止反向或私有导入：

1. `strip_coil_intake`：带钢钢卷区段测厚帧接入、因果时间戳水位截断（阻断未来窗口穿越）、焊缝/填充/哨兵值掩码隔离，以及按 `(coil_id, zone_idx, ts_ms)` 规范排序。
2. `zinc_gauge_align`：高基线锌层克重与气刀风压的锚点中心化对齐，防止大偏移量导致的有效数字抵消，并提供零方差与空区段保护。
3. `airknife_shard_agg`：基于误差补偿双精度累加器与规范键序的多区段分片确定性归约，支持任意切批、乱序与多分片合并数值一致，以及迟到钢卷分片精准撤回；分片负载同时持久化完整累加器状态（`shard_state`），服务重启后可逐标量精确复原。
4. `coating_param_step`：气刀狭缝与风压微批梯度误差累积、对称裁剪、指数衰减更新，并在策略换版或回滚时严格隔离旧版残留累加器；支持把整组有效分片的单次规范步进结果直接采纳为当前偏置设定值（canonical adopt），以及按覆盖率/稳定性阻尼的临时提前步进。
5. `dross_anomaly_gate`：带钢边部过镀与锌渣异常评分，采用最大值平移指数权重归一以防止极端置信分上溢或下溢，同时保证掩码槽位零权重贡献。
6. `galv_policy_store`：SQLite WAL 事务存储（`galv_policies`、`coil_shards`、`coating_audit_rows`、`report_groups`、`adjustment_receipts`），基于 `BEGIN IMMEDIATE` 实现版本乐观锁、批次幂等去重、撤回幂等（重复撤回只记 `IDEMPOTENT_REPLAY`，不重复扣减）、迟到分片撤回与版本回滚。
7. `coating_parity_suite`：逐条/微批/合批/乱序/分片/掩码五态对拍器、故障重放校验与 `tracemalloc` O(N) 流式内存基准套件。
8. `adjustment_timing`：拆批 cohorts 的系统侧调机时机门控 `AdjustmentTimingGate`。到齐（声明 `expected_batch_count` 满足或 `is_final`）时输出 `settle`，按全部有效分片的单次规范归约给出与整批严格一致的偏置；未到齐时依据覆盖率、最少样本数与梯度漂移稳定性，在 `defer`（继续等待）与 `apply_provisional`（带阻尼的提前微调，阻尼随覆盖率增大、受裁剪约束以防抖动）之间决策；每次决策的原因码、覆盖率、梯度漂移、阻尼与策略阈值全部写入回执 `adjustment.decision_basis` 并落 `adjustment_receipts` 表。撤回/重启/回滚后的对账一律输出 `reconcile`，按剩余有效分片重建规范偏置。

顶层编排入口位于 `coordinator.py`、`http_api.py` 与 `cli.py`，负责将 `galv_policy_store` 的生效策略版本一致传播至下游的对齐、参数更新与锌渣门控三个子包，并以一把可重入协调锁串行化“持久化提交 + 内存归约 + 调机决策”临界区，保证并发乱序上报下到齐即等价。

## HTTP API 接口说明

服务基于 `http.server.ThreadingHTTPServer` 实现，所有响应均为 UTF-8 JSON：

- `GET /healthz`：健康检查，返回当前生效气刀策略版本。
- `GET /routes`：返回已注册端点列表及用途说明。
- `POST /api/v1/galvanizing/coils`：提交带钢测厚帧批次（支持 `batch_id` 幂等去重与 `expected_version` 乐观锁校验）。可选拆批协作字段：`group_id`（或 `cohort_id`/`batch_group_id` 等别名；缺省时若本批帧只含一个 `coil_id` 则自动按钢卷归组，否则按 `batch_id` 自成一组）、`expected_batch_count`（或 `total_batches`/`expected_shards`）、`is_final`（或 `last_batch`/`complete`）、`timing_policy`（阈值覆盖）。响应除原有归约快照外，新增 `adjustment`（含 `decision`、`reason_codes`、覆盖率、梯度漂移、阻尼、`zone_offsets`/`canonical_zone_offsets` 与 `decision_basis`）以及顶层 `adjustment_decision`/`decision_basis` 回执依据；幂等重放返回该批次首次回执的同一决策，不重复处置。
- `GET /api/v1/galvanizing/policy`：查询当前生效策略、可用历史版本、参数累加器隔离状态、合并区段快照与 `current_adjustment`。
- `GET /api/v1/galvanizing/audit?limit=50`：查询**当前生效策略版本**下的有效已提交分片（`active_shards`/`effective_shards`）、跨版本存活分片（`cross_version_live_shards`）、已废弃策略版本（`discarded_policy_versions`）、完整 WAL 审计流水 `audit_rows`、当前版本过滤的 `effective_audit_rows`、调机回执 `adjustment_receipts` 与 cohort 状态；支持 `policy_version=` 过滤与 `scope=effective`（审计流水也只保留生效版本事件）。append-only 全量流水不删除废版切换/回滚历史，但废版分片不进入有效分片与偏置对账。
- `GET /api/v1/galvanizing/adjustments?group_id=&limit=`：查询拆批 cohort 的调机决策回执与分组跟踪状态。
- `POST /api/v1/galvanizing/adjust/settle`（别名 `/api/v1/galvanizing/reconcile`、`/api/v1/galvanizing/coils/settle`）：在到齐信号缺失时强制按当前有效分片做一次规范整批结算/对账，回执同样留依据。
- `POST /api/v1/galvanizing/rollback`：执行气刀策略版本回滚或新版本发布，并同步清空旧版残留参数累加器、从 WAL 重建当前生效版本的合并状态与偏置。
- `POST /api/v1/galvanizing/retract`：对迟到或复检不合格的已提交分片执行撤回；存储层与协调层均幂等，撤回后从剩余有效分片**重建**规范偏置（等价于只报有效批次），响应携带 `adjustment.decision=reconcile` 与依据；重复撤回返回首次对账回执且不追加重复 `SHARD_RETRACT`。

### 拆批等价与调机时机不变量（验收要点）

- 并发乱序上报、全部到齐后，`param_state.zone_offsets` 与“全部帧一次性整批归约 + 单次参数步进”的偏差 `<= 1e-10`（仓库演练中为 `0.0`）。
- 服务重启（同一 SQLite 文件）后，合并计数、区段统计与偏置从 `coil_shards.payload_json` 的完整累加器状态复原；此时撤回任一批次，偏置与直接归约剩余批次一致（`<= 1e-10`）。
- 策略发布/回滚后，工作状态只按当前 `is_active=1` 版本的未撤回分片重建；旧（废）版分片与决策不混入当前有效审计与偏置。
- 批次提交重试与撤回重试均不产生第二次处置：提交靠 `batch_id` + 摘要幂等，撤回靠 `retracted` 标志 + 回执幂等。
- 调机时机由系统门控决定：到齐必调且为规范整批值；未到齐时满足覆盖率/样本/稳定性才发阻尼临时微调，否则等待；所有判定依据随回执持久化。
- 性能：`cli bench --items 480 --batches 10` 的吞吐、P95 与 `tracemalloc` 峰值/增长比与初始现线快照同量级（热路径 `coating_parity_suite` 未改）；协调器新增逻辑为每批 O(Zones) 常数标量合并，无平方级历史缓存。

## 二期演进预留接口

在保持当前版本全部功能与测试契约稳定的前提下，架构已在 `docs/DESIGN.md` 与 `docs/SPEC.md` 中预留三类扩展演进挂钩：

- 动态变长钢卷混合微批打包对齐（跨规格钢卷混排不串扰的区段分组归约钩子）。
- 双版本灰度影子回滚隔离（主策略与候选策略并行评估、无损切换与瞬时回退）。
- 漂移测厚探头自适应降权与增量对账快照（面向异常分片软降权的增量核对机制）。

## 可选容器化部署

如需通过容器方式对外暴露服务（宿主机端口 `18454` 映射容器 `8000`），可执行：

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18454/healthz
```
