> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 热镀锌气刀锌层附着量批处理分片聚合与重排等价（`galv_knife_reduce`）

面向连续热镀锌生产线（CGL）气刀测厚与锌层附着量在线分析场景的纯 Python 3.11 标准库后端工程。系统接收来自多区段 XRF 镀层测厚仪与气刀风压传感器的钢卷采样批，通过因果水位截断、焊缝与填充掩码隔离、高基线中心化对齐、双精度补偿分片归约与边部锌渣异常筛选，确保逐条、微批、合批、乱序、多分片及掩码填充五种执行形态下计算结果保持严格数值一致，并结合 SQLite WAL 持久化气刀策略版本、分片提交幂等键与回滚审计流水。

## 本地运行与测试（零第三方依赖）

本工程仅依赖 Python 3.11 标准库，无需安装任何第三方包即可直接运行全量单元测试与命令行诊断：

```bash
# 运行全部 8 个独立测试模块（标准库 unittest）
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

# 4. 启动本地标准库 HTTP API 服务（默认 127.0.0.1:8000）
PYTHONPATH=src python3 -m galv_knife_reduce.cli serve --host 127.0.0.1 --port 8000
```

## 系统架构与七个独立业务子包

工程在 `src/galv_knife_reduce/` 下按严格有向无环图（DAG）拆分七个职责独立的业务子包，每个子包均通过 `dto.py`、`facade.py` 与 `__init__.py` 暴露稳定公共门面，跨子包禁止反向或私有导入：

1. `strip_coil_intake`：带钢钢卷区段测厚帧接入、因果时间戳水位截断（阻断未来窗口穿越）、焊缝/填充/哨兵值掩码隔离，以及按 `(coil_id, zone_idx, ts_ms)` 规范排序。
2. `zinc_gauge_align`：高基线锌层克重与气刀风压的锚点中心化对齐，防止大偏移量导致的有效数字抵消，并提供零方差与空区段保护。
3. `airknife_shard_agg`：基于误差补偿双精度累加器与规范键序的多区段分片确定性归约，支持任意切批、乱序与多分片合并数值一致，以及迟到钢卷分片精准撤回。
4. `coating_param_step`：气刀狭缝与风压微批梯度误差累积、对称裁剪、指数衰减更新，并在策略换版或回滚时严格隔离旧版残留累加器。
5. `dross_anomaly_gate`：带钢边部过镀与锌渣异常评分，采用最大值平移指数权重归一以防止极端置信分上溢或下溢，同时保证掩码槽位零权重贡献。
6. `galv_policy_store`：SQLite WAL 事务存储（`galv_policies`、`coil_shards`、`coating_audit_rows`），基于 `BEGIN IMMEDIATE` 实现版本乐观锁、批次幂等去重、迟到分片撤回与版本回滚。
7. `coating_parity_suite`：逐条/微批/合批/乱序/分片/掩码五态对拍器、故障重放校验与 `tracemalloc` O(N) 流式内存基准套件。

顶层编排入口位于 `coordinator.py`、`http_api.py` 与 `cli.py`，负责将 `galv_policy_store` 的生效策略版本一致传播至下游的对齐、参数更新与锌渣门控三个子包。

## HTTP API 接口说明

服务基于 `http.server.ThreadingHTTPServer` 实现，所有响应均为 UTF-8 JSON：

- `GET /healthz`：健康检查，返回当前生效气刀策略版本。
- `GET /routes`：返回已注册端点列表及用途说明。
- `POST /api/v1/galvanizing/coils`：提交带钢测厚帧批次（支持 `batch_id` 幂等去重与 `expected_version` 乐观锁校验）。
- `GET /api/v1/galvanizing/policy`：查询当前生效策略、可用历史版本、参数累加器隔离状态及合并区段快照。
- `GET /api/v1/galvanizing/audit?limit=50`：查询有效已提交分片与 SQLite WAL 审计流水。
- `POST /api/v1/galvanizing/rollback`：执行气刀策略版本回滚或新版本发布，并同步清空旧版残留参数累加器。
- `POST /api/v1/galvanizing/retract`：对迟到或复检不合格的已提交分片执行撤回，精确剔除其对区段统计的贡献。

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
