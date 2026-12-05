# 金融实时湖仓与风险数据平台

面向银行卡交易、实时风控和信贷经营的本地数据工程项目。平台整合 Kafka、Flink、Spark、Delta Lake、Doris 和 Airflow，提供批流入仓、质量门禁、指标发布、血缘治理及 BI 看板。用合成数据复现重复、乱序、迟到、冲正和标签滞后等场景。

## 数据链路

| 领域 | 链路与产出 |
| --- | --- |
| 银行卡离线湖仓 | PostgreSQL 和 S3 导出 → Spark → lakeFS 与 Delta Bronze / Silver / Gold → dbt、Trino。结算、交易维度和成熟欺诈标签均可追溯。 |
| 银行卡实时湖仓 | Kafka → Flink 原始落地、去重、窗口和规则 → Doris 实时查询；Spark 增量发布 Delta 授权事实。 |
| 调度与对账 | Airflow 按业务日等待导出、执行质量门禁并通过 Dataset 发布下游。日对账等候两侧数据到齐，核验 Delta 与 Doris 的授权 ID、金额和渠道。 |
| 数据治理 | Debezium 捕获源变更，DataHub 发布目录、表与主题血缘、质量结果和指标元数据。 |
| 信贷分析 | 信贷源 PostgreSQL → 增量抽取 → dbt → 信贷指标与统一 Superset。卡域和信贷域分别实施数据访问权限。 |
| 风险运营 | 规则告警、案件反馈及成熟结果分析；Feast 支持特征物化，漂移报告可定时运行。训练与预测可按需开启。 |

## 本地启动

需要 Python、Git 和运行 Linux 引擎的 Docker Compose v2。以下从仓库根目录执行，Windows 可使用 Git Bash，或使用 PowerShell 下的 `.venv/Scripts/python.exe`。先启动卡域核心组件并导入小规模合成数据。

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python infra/make_env.py
docker compose -f infra/docker-compose.yaml --profile core up -d --wait
python infra/init_infra.py
python generator/generate.py --scale 0.05
python generator/check_data.py
python generator/load_source.py --part core_banking
python generator/load_source.py --part exports
```

上述命令在项目源码目录中运行。卡域初始化后，按源码中的 `docs/runbooks/financial-platform.md` 初始化 lakeFS，再分组启动批处理、实时、治理和 BI。手册也包含信贷接入、启用 19 个 Airflow DAG、合成日批投递及故障恢复。初始化生成的凭据保存在本地 `.env`。

## 看板与服务

| 服务 | 本地入口 | 用途 |
| --- | --- | --- |
| Superset | [18088](http://127.0.0.1:18088) | 银行卡交易、风险和信贷经营看板 |
| Grafana | [链路诊断](http://127.0.0.1:13000/d/financial-ops) | Kafka 积压、Flink checkpoint、Doris 入库和 Airflow 新鲜度 |
| Airflow | [8082](http://127.0.0.1:8082) | DAG 状态、质量门禁、发布和补跑 |
| Flink | [8088](http://127.0.0.1:8088) | 流作业状态及 checkpoint |
| DataHub | [9002](http://127.0.0.1:9002) | 数据目录、血缘及质量结果 |
| 指标 API | [18000/docs](http://127.0.0.1:18000/docs) | 查询卡域和信贷域指标及定义 |

## 验收结果

2026-11-28 合成业务日的 Bronze、Silver 和 Gold 均成功发布。Gold 回读 399 笔已结算交易，37 项 dbt 检查通过。Delta 与 Doris 的 400 笔授权逐笔匹配，合计 196,249,000 VND。实时巡检验证了 9 个 Flink 作业和 5 个 Doris 加载任务。共享 Docker 的持续运行测试曾因 WSL I/O 故障中断。生产数据验收需要获批的数据源和独立对账基准。

## 本地项目目录

- `docs/financial-data-contracts.md` 记录数据字典与指标口径。
- `docs/financial-validation.md` 记录验收结果和复核方式。
- `generator/` 提供合成数据与回放，`pipelines/` 包含 Airflow、Spark、Flink 和 dbt，`infra/` 提供部署配置，`services/` 包含平台 API。
