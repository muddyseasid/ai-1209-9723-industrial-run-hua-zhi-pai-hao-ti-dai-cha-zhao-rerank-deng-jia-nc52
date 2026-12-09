# 系统架构设计 (`grease_sub_rank`)

## 1. 设计目标

`grease_sub_rank` 解决工业润滑脂替代品推荐场景下的两个工程问题：
1. **批不变与分片等价**：同一批润滑脂替代候选集，无论按逐条、任意微批大小、整批、随机乱序或按 NLGI 稠度分片输入，最终特征归约统计量、成对排序损失、梯度更新与前 K 替代排序结果必须保持等价。
2. **混用安全与版本一致**：依据活跃规则版本执行特征缩放、缺失哨兵隔离、未来时间窗过滤与稠化剂混用禁令拦截；发生规则回滚或迟到批次撤回时，下游累积态与审计水位同步冻结旧版本脏状态。

## 2. 子包分层与有向无环依赖

系统划分为 9 个职责独立的领域子包，全部位于 `src/grease_sub_rank/` 下，严格遵循有向无环依赖（仅通过 `__init__.py`、`contracts.py`、`service.py` 暴露门面）：

- **`lube_query_batch`**：替代查询候选接入、时间窗边界校验、规范排序键生成、微批切分及按 NLGI 稠度分片。
- **`grease_rule_wal`**：基于 SQLite WAL 的规则版本台账、检查点快照、幂等批次提交、乐观锁校验、版本回滚与迟到批次撤回。
- **`thickener_mask_norm`**：读取规则版本快照，执行偏移不变特征缩放、零方差除零保护、缺失哨兵掩码、填充槽位零贡献屏蔽及不兼容稠化剂槽位掩码。
- **`grade_shard_merge`**：跨 NLGI 牌号分片与微批边界的规范有序高精度累加归约器，保证合并结果不随输入切分或顺序变化。
- **`sub_rank_stepper`**：成对替代排序损失计算、稳定指数差值变换、确定性梯度累积、L2 范数裁剪、步长衰减调度与规则版本一致性校验。
- **`incompat_mix_gate`**：稠化剂混用禁令隔离、多态偏差核验与安全提交门控，拦截过期版本或超出容差的批次提交。
- **`lube_audit_check`**：批前/批后数值对账摘要、混用拦截统计与审计日志记录，支持回滚后陈旧批次冻结追踪。
- **`grease_fuzz_bench`**：五态等价对拍验证器、故障注入回放器及带 `tracemalloc` 内存观测的线性复杂度基准工具。
- **`inspection_release`**（送检放行）：在用牌号登记、正式送检批覆盖统计与放行策略（覆盖率 quorum/每牌号批次数/自动放行）、暂存规则的覆盖门控激活、只读新规试算（拆批乱序 vs 整单规范序流式对拍、榜单与新增混用告警）、2× 时间/内存预算度量，以及换版后未结旧批次的迟到/重投拒收编排。`rule_release_gate`、`release_coordinator`、`release_gate`、`rule_release` 为同一实现的别名门面。

## 3. 跨模块规则版本传播机制

1. `grease_rule_wal` 维护单一活跃规则版本及特征缩放偏移/尺度、混用禁令矩阵、裁剪阈值与偏差容差。
2. `thickener_mask_norm`、`grade_shard_merge` 与 `sub_rank_stepper` 绑定同一规则版本执行特征映射、分片归约与梯度步进；每个输出张量/更新包均携带 `rule_version_id`。
3. `incompat_mix_gate` 与 `lube_audit_check` 在提交门控阶段再次核对当前活跃版本、检查点有效性及撤回列表；若发生版本回滚或批次撤回，旧版本中间态将被拒绝提交并记入冻结审计记录。

## 4. 送检放行与双轨并发机制 (`inspection_release`)

1. **暂存而非立即切换**：混用禁令新规通过 `RuleLedgerStore.stage_rule_version` 落为 `is_active=0` 的版本；放行计划绑定目标版本与**在用牌号**集合。放行前 `get_active_rule()` 仍是旧规，线上 `/batches` 与既有榜单不受新规影响，从根上避免“规则刚换、证据未齐就错荐”。
2. **覆盖即放行**：正式送检批写入 WAL 新增的 `inspection_batches`（按 `inspection_batch_id` 幂等），协调器按放行策略统计每个 required 在用牌号在目标版本下、处于 `count_statuses` 的批次数；达到 `min_coverage_ratio`（默认 1.0，即全部在用牌号；不必覆盖目录内全部牌号）且 `min_batches_per_grade` 后，`auto_release` 在最后一笔正式送检登记的同一把协调锁内调用 `activate_rule_version`，翻转活跃版本、写 `RELEASE` 事件并围栏 `open_rule_batches` 中的旧版本在途批次。
3. **试算/正式双轨隔离**：`compute_trial`/`execute_trial_pass` 只读取不可变 `RuleSnapshot` 与候选数据，复用 `normalize_candidate_sequence`（跳过与排序无关的统计）、`reduce_normalized_slice`、`merge_shard_accumulators`、`PairwiseGradientAccumulator`，输出拆批乱序与整单规范序两套签名并比对；全程不调用任何 `inspection_batches`/`batch_commits`/checkpoint 写入。正式送检与试算可在 `ThreadingHTTPServer` 与线程池中并发，协调器锁 + SQLite 单连接 RLock 保证覆盖计数与“恰好一次 RELEASE 事件”。
4. **放行后榜单/告警按新规更新**：`build_board` 在目标规则下生成 Top 替代榜与确定性 `MixAlert`（`alert_id` 由 release/query/candidate/reason 哈希得到），并以 `replace_release_alerts`/`save_release_board` 原子替换；相对放行前活跃旧规矩阵判定 `is_new_ban`，新增禁令为 HIGH，且被禁候选不可能进入 Top 榜（门控已有泄漏校验）。
5. **旧批次换版拒收**：生产管线在接入后 `register_open_batch`、提交成功后 `settle_open_batch`；激活/发布/回滚都会把非目标版本的 `OPEN` 行置为围栏态。此后迟到声明旧版本（`guard_unsettled_old_batch`）、同 `batch_id` 重注册、同键新提交均抛 `StaleRuleBatchError`（`VersionConflictError` 子类 → HTTP 409）；已提交结算的旧批次同 `commit_key` 重放仍走幂等回执，不违反既有契约。
6. **性能预算**：`measure_trial_budget` 以 `cli bench` 同构的单遍生产形态（含完整掩码统计）为现网基线，时间取 3 次中位数、内存取独立 `tracemalloc` 窗口峰值；试算主路径为同构单遍流式（精简归一化），实测千条大偏移下时间比约 0.9、内存比约 1.1，远低于 2× 上限；等价对拍的双模式开销属于验证成本，其 `batch_invariant`/差值随报告与回放用例输出。
