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

## 最终交付与验收成果

项目用两套合成业务数据完成了从接入、加工、质量门禁到指标和看板的本地验收。交付包含部署配置、回放工具、调度任务、数据模型、治理与 BI 配置，以及复验手册。

| 交付 | 实测结果 |
| --- | --- |
| 可调度的银行卡日批 | 2026-11-28 合成业务日由定时 DAG 识别源文件，通过质量门禁并自动发布 Bronze、Silver 和 Gold。回读 399 笔已结算交易，37 项 dbt 检查全部通过。 |
| 实时授权与批流对账 | 验证 9 个 Flink 作业及 5 个 Doris 加载任务。Delta 与 Doris 逐笔匹配 400 笔授权，合计 196,249,000 VND。 |
| 目录、治理和发布 | Airflow 共启用 19 个 DAG。DataHub 回读源库、Kafka 与 Doris 的物理血缘以及 170 项成功质量结果。 |
| 看板与指标服务 | Superset 实测渲染 5 张看板、54 个图表。Grafana 的链路和授权诊断实测执行 24 个数据源查询。 |
| 特征与风险反馈 | Feast 在线抽查 200 张卡，缺失、值不符和过期均为 0。案件状态变更回读至湖仓，漂移任务生成独立报告。 |

验收范围为本机合成数据。生产数据对账和共享 Docker 的长期运行需要单独验收。

## 本地项目目录

- `docs/financial-data-contracts.md` 记录数据字典与指标口径。
- `docs/financial-validation.md` 记录验收结果和复核方式。
- `generator/` 提供合成数据与回放，`pipelines/` 包含 Airflow、Spark、Flink 和 dbt，`infra/` 提供部署配置，`services/` 包含平台 API。
- `extensions/loan-analytics/` 提供信贷抽取、建模、看板刷新和负载验证。
