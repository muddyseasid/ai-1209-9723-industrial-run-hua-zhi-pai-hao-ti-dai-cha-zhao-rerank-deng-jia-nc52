# 接口与数据契约规范 (`grease_sub_rank`)

## 1. 核心数据对象

### 候选记录 (`GreaseQueryCandidate`)
- `query_id`: 替代查询单号（如 `Q-2026-001`）
- `candidate_id`: 候选牌号唯一标识（如 `LUBE-LC2-180`）
- `nlgi_shard`: NLGI 稠度分片标签（`NLGI-000`、`NLGI-00`、`NLGI-0`、`NLGI-1`、`NLGI-2`、`NLGI-3`）
- `seq_index`: 候选在原始查询中的序号
- `window_ts`: 配方生效时间戳（Unix 秒，须不晚于批处理截止时间 `cutoff_ts`）
- `target_thickener`: 目标设备原用润滑脂稠化剂体系
- `thickener_type`: 候选润滑脂稠化剂体系
- `features`: 数值特征映射（`dropping_point_c`、`base_oil_visc_40c`、`base_oil_visc_100c`、`nlgi_grade`、`four_ball_weld_n`、`worked_penetration_dmm`、`operating_temp_max_c`、`copper_corrosion_score`），缺失哨兵 `-999.0` 或非有限值将被隔离
- `thickener_slots`: 长度固定的稠化剂兼容性槽位向量
- `relevance_tier`: 替代适配等级（整数，越大越适配）
- `is_padded`: 填充槽位标记（`True` 时零贡献且不计入有效计数）

### 规则版本 (`RuleSnapshot`)
- `version_id`: 递增整型版本号
- `rule_tag`: 规则标签
- `feature_scales` / `feature_offsets`: 各物理特征的参考尺度与基线偏移
- `thickener_ban_matrix`: 目标稠化剂到禁止混用稠化剂集合的映射
- `decay_rate`: 步长指数衰减系数 `(0, 1]`
- `clip_norm`: 梯度 L2 裁剪上限
- `parity_tol`: 五态等价最大绝对误差容忍阈值
- `is_active`: 是否为当前唯一活跃版本

## 2. CLI 子命令契约

入口：`python3 -m grease_sub_rank.cli`

| 子命令 | 参数 | 输出 |
|---|---|---|
| `demo` | `--db-path`、`--batch-size` | 运行端到端替代检索重排、五态对拍与混用隔离诊断 JSON |
| `bench` | `--items`、`--batch-size` | 输出吞吐（items/s）、P95 微批时延（ms）、`tracemalloc` 峰值内存（KiB）及线性扩展比 |
| `fault-replay` / `fuzz` | `--seed` | 回放极端尺度、大偏移、零方差、填充/哨兵、未来窗、换版回滚及五态等价验证 |
| `release-demo` / `release` | `--db-path`、`--items`、`--batch-size`、`--seed` | 送检放行全流程叙事演示：覆盖门控、只读试算、自动放行、榜单/告警更新、旧批次拒收、千条大偏移等价与 2× 预算 |
| `release-trial` | `--items`、`--batch-size`、`--seed`、`--no-large-offset` | 新规试算基准：拆批乱序 vs 整单等价、时间/峰值内存对现网基线的倍数与 `within_*_budget` 判定（超预算退出码 1） |
| `release-replay` / `release-fuzz` | `--seed` | 回放覆盖门控、quorum、试算只读、并发送检+试算、榜单告警、旧批次迟到/重投拒收、千条大偏移与 2× 预算共 12 场景 |
| `serve` | `--host`、`--port`、`--db-path` | 启动标准库 HTTP API 服务 |

## 3. HTTP API 契约

| 方法与路径 | 说明 | 状态码 |
|---|---|---|
| `GET /healthz` | 服务健康状态、当前活跃规则版本与存储状态 | `200` |
| `GET /routes` | 全部可用端点清单 | `200` |
| `GET /api/v1/grease/state` | 查询当前活跃规则版本、混用禁令矩阵、有效检查点与冻结批次 | `200` |
| `POST /api/v1/grease/batches` | 提交检索候选批，执行缩放、五态归约校验、排序步进、混用门控与幂等落库 | `200` / `400` / `409` |
| `POST /api/v1/grease/policies/rollback` | 回滚规则至指定版本，失效新版本检查点并冻结陈旧批次 | `200` / `400` / `404` / `409` |
| `GET /api/v1/grease/audit` | 返回批前/批后对账摘要、混用拦截数与审计日志 | `200` |
| `GET /api/v1/grease/in-use-grades` | 列出在用牌号及其目标稠化剂/NLGI 分片/关键标记 | `200` |
| `GET /api/v1/grease/releases` | 列出全部送检放行计划与实时覆盖报告 | `200` |
| `POST /api/v1/grease/releases` | 开立放行计划；可带 `new_rule` 暂存新规版本、`in_use_grades`、`min_coverage_ratio`、`min_batches_per_grade`、`auto_release` | `200` / `400` / `409` |
| `GET /api/v1/grease/releases/{release_id}` | 查询单个放行计划与 `CoverageReport`（已覆盖/缺失牌号、比例、ready） | `200` / `404` |
| `POST /api/v1/grease/releases/{release_id}/inspections` | 登记正式送检批（幂等 `inspection_batch_id`），写入正式台账并重算覆盖；满足策略时自动放行 | `200` / `400` / `404` / `409` |
| `POST /api/v1/grease/releases/{release_id}/evaluate` | 重算覆盖并按策略自动放行 | `200` / `404` / `409` |
| `POST /api/v1/grease/releases/{release_id}/release` | 覆盖达标后激活暂存规则、围栏未结旧批次、可选随 `items` 重建榜单/告警；未达标返回 `409 coverage_not_ready`（`force=true` 可强制） | `200` / `400` / `404` / `409` |
| `POST /api/v1/grease/releases/{release_id}/trial` | 只读新规试算：拆批乱序 vs 整单等价签名、Top 替代榜、新增/持续告警、耗时与峰值内存及 2× 预算字段；不落任何台账 | `200` / `400` / `404` |
| `POST /api/v1/grease/releases/{release_id}/board` | 按放行规则计算并持久化替代榜与混用告警 | `200` / `400` / `404` |
| `GET /api/v1/grease/releases/{release_id}/board` | 读取最近一次物化的替代榜/告警 | `200` |
| `GET /api/v1/grease/alerts?release_id=` | 列出混用告警（含 `is_new_ban`、严重度、原因码） | `200` |
| `POST /api/v1/grease/inspections`、`/trials`、`/board`、`/release`、`/policies/release`、`GET /api/v1/grease/board` | 上述能力的扁平别名路由（`release_id` 可在体中给出或取最新计划） | 同上 |
| 其他未知路径 | 统一 JSON 错误响应 | `404` |

### 3.1 送检放行领域对象

- `InUseGrade`（`grade_id`、`grade_name`、`nlgi_shard`、`target_thickener`、`critical`）：当前在用牌号，是覆盖门控的统计范围；目录中其他牌号的送检不计入。
- `FormalInspectionBatch`（`inspection_batch_id` 主键幂等、`grade_id`、`release_id`、`rule_version_id`、`status`、`sample_count`、`result`）：仅正式送检批写入 `inspection_batches` 表；试算不写该表。
- `ReleasePolicy`（`min_coverage_ratio` 默认 1.0、`min_batches_per_grade` 默认 1、`count_statuses`、`auto_release`）与 `CoverageReport`（`covered_grade_ids`/`missing_grade_ids`/`coverage_ratio`/`ready`/逐牌号 `GradeCoverage`）。
- `ReleasePlan` 状态机：`PENDING -> READY -> RELEASED`（`auto_release=true` 时覆盖达标即由正式送检登记触发 `RELEASE` 策略事件并激活规则）。
- `TrialReport`：`batch_invariant`、`max_feature_delta/max_weight_delta/max_loss_delta`、`ranking_exact_match`、`ban_set_exact_match`、`top_substitutes`、`alerts`、`elapsed_ms`、`peak_memory_kib`、`time_ratio/memory_ratio/within_time_budget/within_memory_budget`。
- 换版围栏：`open_rule_batches` 跟踪在途批次；`activate_rule_version`/`publish_rule_version`/`rollback_to_version` 将非当前版本的 `OPEN` 批次置为 `STALE_AFTER_RELEASE`/`STALE_AFTER_ROLLBACK`；其后迟到声明旧版本或同 `batch_id`/`commit_key` 重投均抛 `StaleRuleBatchError`（`VersionConflictError` 子类，HTTP `409`）；已 `COMMITTED` 批次的同键重放仍返回 `replayed=true`。
