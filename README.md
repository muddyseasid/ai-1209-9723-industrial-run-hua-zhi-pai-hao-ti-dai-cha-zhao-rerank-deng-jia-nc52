> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# Grease Substitute Rank (`grease_sub_rank`)

工业润滑脂牌号替代查找重排等价与批不变服务，面向润滑脂滴点、基础油运动粘度、NLGI 稠度等级、四球烧结负荷及稠化剂体系的替代候选检索与确定性重排。

## 核心能力

- **零第三方依赖**：基于 Python 3.11 标准库实现（`sqlite3`、`http.server`、`decimal`、`math`、`dataclasses`、`tracemalloc`、`unittest`）。
- **批不变数值归约**：逐条流式、微批切分、整批一次、乱序重排与按 NLGI 牌号分片合并输出一致的排序权重与成对损失。
- **稠化剂混用禁令隔离**：在特征缩放与排序门控阶段强制识别不兼容稠化剂体系（如膨润土与皂基、聚脲与磺酸钙、全氟聚醚与烃类皂基、钠基与水敏体系），将禁混槽位归零并隔离输出。
- **规则版本化与回滚隔离**：通过 SQLite WAL 账本管理缩放规则版本、检查点快照、幂等提交键与迟到批次撤回，回滚后自动冻结陈旧版本批次与失效检查点。
- **在用牌号送检放行**：新混用禁令规则先以 staged 版本存在，替代榜继续按旧活跃规则服务；系统按**在用牌号**的正式送检批覆盖情况（可配覆盖率阈值与每牌号批次数）自动决定放行时点，不必等全目录牌号测齐、也不会在证据不足时过早切换。
- **试算/正式双轨隔离**：新规试算为纯只读的拆批乱序 vs 整单对拍，绝不写入正式台账；正式台账只记录正式送检批。放行后替代榜与混用告警按新规重建；换版瞬间未结旧规则批次（迟到或重投）一律 `409` 拒收，已提交批次仍保持幂等重放。
- **千条大偏移批不变与 2× 预算**：千条含 `1e12` 大偏移数据按微批拆分散乱序后，权重/损失/榜单与整单一致；试算耗时与 tracemalloc 峰值内存对照现网单遍生产形态均不超过 2 倍。

## 快速运行

```bash
# 运行业务演示并输出诊断摘要
PYTHONPATH=src python3 -m grease_sub_rank.cli demo

# 运行线性时延与峰值内存基准
PYTHONPATH=src python3 -m grease_sub_rank.cli bench --items 1500 --batch-size 50

# 运行五态等价与异常场景回放
PYTHONPATH=src python3 -m grease_sub_rank.cli fault-replay

# 送检放行全流程演示（覆盖门控、并发试算、放行后榜单/告警、旧批次拒收、千条大偏移预算）
PYTHONPATH=src python3 -m grease_sub_rank.cli release-demo --items 1200 --batch-size 50

# 新规试算：千条大偏移拆批乱序 vs 整单等价 + 2x 耗时/内存预算
PYTHONPATH=src python3 -m grease_sub_rank.cli release-trial --items 1200 --batch-size 50

# 送检放行十二场景对抗回放（含并发、覆盖率quorum、换版拒收、预算）
PYTHONPATH=src python3 -m grease_sub_rank.cli release-replay

# 启动 HTTP 服务
PYTHONPATH=src python3 -m grease_sub_rank.cli serve --host 0.0.0.0 --port 8000
```

## 测试验证

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

## 容器部署

```bash
docker compose up -d --build
curl http://127.0.0.1:18412/healthz
```
