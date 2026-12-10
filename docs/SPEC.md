# 工程规格与验收契约（`galv_knife_reduce`）

## 1. 运行环境与依赖边界

- Python 版本：`>= 3.11`，仅使用 Python 3.11 标准库。
- `requirements.txt` 与 `pyproject.toml` 均声明零第三方依赖。
- 存储引擎：内置 `sqlite3`，磁盘路径自动启用 `PRAGMA journal_mode=WAL` 与 `PRAGMA synchronous=NORMAL`，单元测试默认使用 `:memory:` 或临时目录。

## 2. 数值正确性与不变量规格

| 规格项 | 约束条件 | 责任模块 |
| --- | --- | --- |
| 五态切批与重排等价 | 逐条、微批、合批、随机乱序、多分片及填充掩码模式间均值/方差/参数步进最大绝对误差 `<= 1e-12` | `airknife_shard_agg`, `coating_param_step`, `coating_parity_suite` |
| 大基线防抵消 | 锌层读数叠加 `1e8` 级基准偏移时，方差与 z-score 保持双精度有效位且永不为负或 `NaN` | `zinc_gauge_align`, `airknife_shard_agg` |
| 零方差与空区段保护 | 恒定读数区段返回 `zscore = 0.0` 与 `zero_variance_guarded = True`；空/全掩码区段返回有限零统计 | `zinc_gauge_align` |
| 掩码与焊缝零贡献 | `is_padding=True`、`is_weld_seam=True`、`mask_valid=False` 或缺失哨兵帧对均值、方差、参数步进与异常权重贡献严格为 `0` | `strip_coil_intake`, `airknife_shard_agg`, `dross_anomaly_gate` |
| 因果水位截断 | `frame.ts_ms > watermark_ms` 的未来帧严格阻断，不参与任何下游统计 | `strip_coil_intake` |
| 极端置信分稳定归一 | `dross_logit` 处于 `[-1200, +1200]` 区间时，有效槽位权重和为 `1.0` 且无 `NaN`/`Inf` | `dross_anomaly_gate` |
| 策略版本一致与隔离 | 策略切换或回滚通过 `BEGIN IMMEDIATE` 乐观锁保护，旧版提交抛冲突异常，参数累加器强制清空隔离 | `galv_policy_store`, `coating_param_step`, `coordinator` |
| 迟到分片撤回等价 | 撤回任一已合并分片后的区段均值与方差，与直接归约剩余分片的结果误差 `<= 1e-12` | `airknife_shard_agg`, `galv_policy_store` |
| 流式内存复杂度 | 流式处理 `N` 与 `2N` 帧时仅保留 O(Zones) 累加器状态，无平方级历史缓存增长 | `airknife_shard_agg`, `coating_parity_suite` |
| 拆批偏置整批等价 | 同一钢卷 cohort 的全部拆批以任意顺序（含并发）到齐后，回执/策略状态中的气刀偏置与“全部有效帧一次性整批归约 + 单次参数步进”误差 `<= 1e-10`（确定性数据下为 `0`） | `adjustment_timing`, `coordinator`, `coating_param_step` |
| 重启状态复原 | 以文件 SQLite 重启 `GalvanizingCoordinator` 后，从 `coil_shards.payload_json.shard_state` 复原全部补偿累加器，合并计数/统计/偏置与重启前一致；随后撤回任一批次仍满足撤回等价 | `airknife_shard_agg`, `galv_policy_store`, `coordinator` |
| 撤回后有效批次等价 | 进程内或重启/回滚后撤回批次，偏置必须由剩余未撤回且属于当前生效策略版本的分片重建，等于“只上报有效批次”的规范结果 `<= 1e-10`；空 cohort 偏置归零 | `coordinator`, `adjustment_timing` |
| 重试不重复处置 | 同一 `batch_id` 摘要一致的提交重放返回 `idempotent_replay` 与首次回执；同一 `batch_id` 撤回重放返回首次对账回执，`SHARD_RETRACT` 审计仅一条，参数状态不二次更新；并发同键提交仅一次 `BATCH_COMMIT` | `galv_policy_store`, `coordinator` |
| 废版审计隔离 | `GET /audit` 的 `active_shards`/`effective_shards` 仅含 `retracted=0 AND policy_version=当前生效版本`；已失效策略版本进入 `discarded_policy_versions`/`cross_version_live_shards` 分离视图；append-only `audit_rows` 保留完整历史，`scope=effective` 可只看生效版本事件 | `galv_policy_store`, `coordinator`, `http_api` |
| 调机时机与回执依据 | 每次提交回执含 `adjustment.decision ∈ {settle, reconcile, apply_provisional, defer, replay}` 与 `decision_basis`（原因码、`received/expected_batches`、`coverage_ratio`、`gradient_drift/stable`、`damping_factor`、阈值、证据批次）；到齐必 `settle` 且偏置为整批规范值；未到齐仅在覆盖率/样本/稳定性满足时发阻尼临时步，否则 `defer`；依据落 `adjustment_receipts` 表 | `adjustment_timing`, `coordinator`, `galv_policy_store` |
| 性能不劣于现线 | `bench --items 480 --batches 10` 的吞吐/P95/`tracemalloc` 峰值与 `memory_growth_ratio` 与初始快照同量级；协调器每批新增开销为 O(Zones) 标量运算与常数行持久化，无 O(N²) 历史扫描 | `coating_parity_suite`, `adjustment_timing`, `coordinator` |

## 3. SQLite WAL 数据表规格

1. `galv_policies`：主键 `version`，记录目标克重、基线偏置、额定风压、额定狭缝、锌渣 z-score 阈值、步长、裁剪上限、衰减系数与激活标志 `is_active`。
2. `coil_shards`：主键 `batch_id`，外键关联 `galv_policies(version)`，记录分片标识、水位、有效帧数、隔离卷数、确定性摘要 `digest`、序列化负载及撤回标志 `retracted`。负载信封同时包含可读 `shard` 快照与完整补偿累加器 `shard_state`（含锚点/补偿和/二阶矩/规范键），以及 `group_id`、`expected_batch_count`、`is_final`，供重启精确复原与 cohort 对账。
3. `coating_audit_rows`：自增主键 `row_id`，记录 `POLICY_BOOTSTRAP`、`BATCH_COMMIT`、`IDEMPOTENT_REPLAY`、`SHARD_RETRACT`、`POLICY_SWITCH`、`POLICY_ROLLBACK`，以及调机决策事件 `ADJUSTMENT_SETTLE`、`ADJUSTMENT_RECONCILE`、`ADJUSTMENT_PROVISIONAL`、`ADJUSTMENT_DEFER`。
4. `report_groups`：主键 `group_key = f"v{policy_version}:{group_id}"`，记录拆批 cohort 的声明批次数、最终标志、状态（`open/settled/reconciled`）、最近决策与依据 JSON。
5. `adjustment_receipts`：主键 `receipt_id`（提交回执为 `receipt:{batch_id}`，撤回对账为 `receipt-retract:{batch_id}`，手动结算为 `receipt-settle:{group_key}`），保存完整调机决策与回执依据 JSON，支撑重试返回同一依据与审计追溯。

## 4. CLI 与 HTTP 契约

### 4.1 CLI 子命令

- `demo`：运行合成钢卷全链路与五态等价检查，输出 JSON 诊断摘要，通过返回退出码 `0`。
- `bench --items N --batches B`：输出吞吐（`throughput_items_per_sec`）、P95 批次时延（`p95_batch_latency_ms`）及 `tracemalloc` 峰值内存比。
- `fault-replay`（别名 `fuzz`）：执行五态对拍、幂等重放、乐观锁冲突、迟到分片撤回与回滚隔离校验，并内嵌 `drill` 端到端验收，全部通过返回退出码 `0`。
- `drill`（别名 `acceptance-drill`、`verify-spec`）：执行 11 项验收检查（并发乱序到齐等价、回执依据、提交重试幂等、重启复原、重启后撤回等价、撤回重试幂等、审计撤回隔离、回滚废版隔离与撤回纠正、早期阻尼调机、到齐规范结算、严重缺批等待），全部通过返回退出码 `0`。
- `serve --host H --port P`：启动 HTTP 服务。

### 4.2 HTTP 状态码约定

- `200 OK`：正常查询、批次提交（含幂等重放及其首次决策回执）、策略切换/回滚、分片撤回（含重复撤回重放）、调机决策查询与强制结算（`/api/v1/galvanizing/adjustments`、`/api/v1/galvanizing/adjust/settle`）。
- `400 Bad Request`：JSON 解析失败、缺少必填字段、`timing_policy`/`limit`/`policy_version` 类型非法或同一 `batch_id` 携带冲突摘要。
- `404 Not Found`：路由不存在、目标策略版本不存在或待撤回/结算的 `batch_id` 不存在。
- `409 Conflict`：乐观锁版本号冲突或旧版累加器越权提交。

### 4.3 调机时机门控默认参数（`adjustment_timing.TimingPolicy`）

- `min_coverage_ratio=0.5`：未到齐 cohort 允许早期临时调机的最低 `received/expected` 覆盖率。
- `min_active_samples=1`：早期调机要求的最少有效帧数。
- `min_damping=0.35`、`max_damping=0.85`：临时步进相对规范梯度的学习增益缩放区间，实际阻尼随覆盖率线性插值，保证提前动作平滑、不产生比整批修正更大的过冲。
- `stability_abs_tol=0.05`、`stability_rel_tol=0.5`：相邻两次规范裁剪梯度的绝对/相对漂移稳定判据（满足其一即稳定；首次评估无基线视为稳定）。
- `enable_provisional=True`：关闭后未到齐一律 `defer`，直到到齐 `settle`。
- 所有阈值均可由提交体 `timing_policy` 覆盖；到齐 `settle` 与撤回 `reconcile` 不受阈值影响，始终以剩余有效分片的规范单次步进为准。

## 5. 二期演进验收预留项

- 混合动态微批打包对齐需补充跨规格 `packing_group_id` 五态对拍测试，要求组间零串扰且同组误差 `<= 1e-12`。
- 灰度影子回滚隔离需支持双版本并行 `shadow_policy_version` 审计对比而不修改主参数累加器状态。
- 自适应离群分片降权需保证降权因子变动可通过增量对账快照重演复现。
