# 金融实时湖仓本地部署与恢复

## 服务和凭据

工作目录为仓库根目录。命令示例使用 Bash。Windows 可用 Git Bash 执行 Shell 脚本，用 `.venv/Scripts/python.exe` 替换 Bash 示例的 Python。Docker Desktop 先启动 Linux 引擎。按阶段启动服务，保留各服务的命名卷。端口默认绑定到本机。

| 服务 | 本机端口 |
|---|---:|
| 卡域源库、Kafka、SeaweedFS S3 | 5433、9092、8333 |
| Spark、Trino、湖仓 WAP | 8080、8090、8001 |
| Airflow、Flink、DataHub GMS、DataHub UI | 8082、8088、8083、9002 |
| Debezium Connect、Doris SQL | 18084、19030 |
| 指标 API、管理 API | 18000、18001 |
| 信贷源库、仓库、统一 Superset | 15433、15434、18088 |

`infra/make_env.py` 生成本地密钥，`infra/prepare_loans.py` 生成独立信贷源、仓库和服务凭据。两处 `.env` 保存在本机。任务和指标 API 使用各自的 Bearer token。指标 API 信贷角色固定来源和租户，从只读账号查询；Superset 信贷看板继续使用原有分支权限。

## 启动卡域核心链路

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python infra/make_env.py
docker compose -f infra/docker-compose.yaml --profile core up -d --wait
python infra/init_infra.py
python generator/generate.py --scale 0.05
python generator/check_data.py
python generator/source_manifest.py --out data/validation/card-source-manifest.json
python generator/load_source.py --part core_banking
python generator/load_source.py --part exports
```

在首次载入交易之后初始化 lakeFS。执行顺序保留原始 WAP 约定，目录迁移后由 DP1 分支写入与验证。

```bash
docker compose -f infra/docker-compose.yaml --profile core --profile batch up -d --build --wait
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --txn-root s3a://lakehouse/bronze
python infra/init_lakefs.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_silver.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_labels.py --as-of 2026-10-15
docker compose -f infra/docker-compose.yaml --profile core --profile batch --profile dbt up -d spark-thrift
dbt build --project-dir pipelines/dbt --profiles-dir pipelines/dbt --exclude tag:card_events tag:card_link
```

启动 Flink 后，提交两个原始落地作业并回放。等待两路各有 checkpoint 和已提交的对象，先运行 Bronze，再运行 Silver 和授权事实。

```bash
docker compose -f infra/docker-compose.yaml --profile core --profile stream up -d --build --wait
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/raw_landing.py --live
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/raw_landing.py --stream app_events --live
python generator/producer.py --limit 20000
python generator/producer.py --topic app_events --limit 20000
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --part landing
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --part landing-app
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_event_silver.py
dbt build --project-dir pipelines/dbt --profiles-dir pipelines/dbt --select tag:card_events
dbt build --project-dir pipelines/dbt --profiles-dir pipelines/dbt --select tag:card_link
```

部署 `orch` 和 `gov` profile 后，先检查 Airflow import errors。按实际导出日期回填 DP1，启用 DP2 的 Dataset 触发和有真实输入的新增 DAG。DP2 保留用于欺诈损失指标的争议标签。首次回填另选业务日期或独立环境，以免用已加载数据判断增量效果。

```bash
docker compose -f infra/docker-compose.yaml --profile core --profile batch --profile orch --profile gov up -d --wait datahub-gms datahub-frontend airflow-scheduler airflow-webserver
docker exec airflow-scheduler airflow dags list-import-errors
```

完成首轮 dbt 构建及 catalog 生成后，在 Airflow 运行 `datahub_metadata`。CDC 和 Doris 完成启动后运行 `card_cdc_reconcile` 与 `realtime_warehouse_health`，用 DataHub 查询实际物理输入与下游表。

### 启用持续调度

启动所需服务并确认 Airflow 导入错误为空后，可用下面的命令统一启用调度。状态写入 Airflow 元数据库。命令先验证所选 DAG 已登记，再开启下游及上游入口。

```bash
python infra/schedule_financial.py status --governance --features --cases --drift
python infra/schedule_financial.py enable --governance --features --cases --drift
```

治理启用需要 DataHub 和 `DATAHUB_ENABLED=true`。Gold 发布自动触发批特征需要 `CARD_ML_FEATURE_SCHEDULE=true`，Feast 物化还需要工作中的注册库和 Redis。开启每日漂移报告使用 `CARD_ML_DRIFT_SCHEDULE=true`。默认只检查模型候选与已有成熟标签，按需生成报告，缺少模型或标签时会报告等待状态。只有明确设置 `CARD_ML_KFP_RETRAIN=true` 时才进入原 Kubeflow 重训分支。

有历史导出待验收时，可在启用命令加 `--replay YYYY-MM-DD`。此日期是业务日期，对应次日导出文件。每日 DP1 会等导出到达才启动 Spark，质量通过后才发布 Dataset。源文件缺失时，新的业务日期仍有独立的运行机会。

每日授权对账每 10 分钟检查一次对应业务日的 Delta 和 Doris 授权事实，两侧均有记录后才逐笔核验授权 ID、金额和渠道。等待时不占执行槽，最长 16 小时。超时或逐笔发现差异均由 Airflow 报错。对已失败的业务日，可通过控制 API 按原业务日补跑 `reconcile_realtime_daily`。

本机只有合成数据时，可为正在等待导出的业务日生成一份新样本。脚本复用原生成器并核对存档卡和商户标识，一次投递同一业务日的授权及次日结算。先运行准备命令核对合成清单，再加 `--publish` 投递。脚本只连接本机 Kafka 和 SeaweedFS。已有相同导出时直接返回，分区含其他交付时拒绝写入。已到齐的结算文件由日批传感器自动发现。

```bash
python generator/demo_daily_delivery.py --day 2026-11-28
python generator/demo_daily_delivery.py --day 2026-11-28 --publish
```

Docker 引擎重启后，启动 Flink JobManager 和 TaskManager，待 TaskManager 注册后运行 `python infra/flink/start_platform_jobs.py`。脚本跳过已有活动实例。已执行受控停机的作业应按保存点恢复流程启动。默认 Airflow 并发为 4，Spark 任务池仍为 1，目录采集按源串行进行。

Docker Hub 的 OpenSearch 镜像下载失败时，可设置 `OPENSEARCH_IMAGE=public.ecr.aws/opensearchproject/opensearch:2.19.3` 后重新启动治理服务。在目录写入完成后，从仓库根目录运行以下检查。

```bash
docker exec -i airflow-scheduler /opt/venvs/datahub/bin/python - < tests/smoke_datahub.py
```

## CDC 和 Doris

```bash
pip install pg8000==1.31.6 PyMySQL==1.1.1
docker compose -f infra/docker-compose.yaml -f infra/compose.extensions.yaml --profile core --profile cdc --profile doris up -d --wait card-connect doris
python infra/cdc/bootstrap.py
python infra/doris/bootstrap.py
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/cdc_landing.py
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/warehouse_events.py
docker exec flink-jobmanager flink run -d -pyfs /opt/flink/jobs/rt_features.py,/opt/flink/jobs/risk_rules.py -py /opt/flink/jobs/card_rule_job.py
docker exec flink-jobmanager flink run -d -pyfs /opt/flink/jobs/rt_features.py -py /opt/flink/jobs/card_risk_windows.py
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/cdc_landing.py --risk
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/ato_cep.py --live
```

CDC 引擎使用独立的 `silver.*_cdc_state` 与 `silver.*_cdc_current`。等待快照和消费追平后执行 `card_cdc_apply`、`card_source_reconcile`。对账时暂停源数据变更，比较行、主键和值。观察 `card_cdc_reconcile` 的 WAL 和 Connect 状态。启用 publication 后，源生成器拒绝重建 CDC 表。Doris 通过 Routine Load 维护副本，观察 `realtime_warehouse_health`，按已结束业务日执行 `reconcile_realtime_daily`。

已有 Doris 环境升级时可用 `python infra/doris/bootstrap.py --load card_risk_5min` 单独配置新增加载任务。Gold 发布后，`publish_doris_dimensions` 从固定 Delta 版本同步卡和商户，逐行核验后切换表名。Flink 的 `dws_card_risk_5min_stream` 按窗口和卡保存最新累计结果，以 SQL 明细聚合视图进行核对。流作业升级时保留 checkpoint 或 savepoint。 [Doris 原子交换文档](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/table/ALTER-TABLE-REPLACE/) · [Trino Delta 时间旅行文档](https://trino.io/docs/current/connector/delta-lake.html)

需要从管理 API 操作作业时，启动接口及其 PostgreSQL 和恢复服务。OpenAPI 文档在本机 `18001/docs`，可查询任务状态、数据集新鲜度和质量记录。停止和恢复流任务使用操作员令牌及唯一请求键。

```bash
docker compose -f infra/docker-compose.yaml -f infra/compose.extensions.yaml --profile core --profile batch --profile stream --profile orch --profile cdc --profile control up -d --wait control-api flink-restore
```

需要在任务发布时记录 Delta 版本组，先启动控制 API 完成数据库迁移，再设置 `CONTROL_PUBLICATION_ENABLED=true` 启动 Airflow。使用 `business_date=YYYY-MM-DD` 调用支持日期补跑的任务。规则通过控制 API 发布并激活，设置 `RISK_POLICY_FROM_CONTROL=true` 启动 Flink 提交端和恢复服务，作业在提交或从 savepoint 恢复时固定读取当前版本。

## 信贷与 Superset

创建共享内网 `financial-loan-bridge`，然后启动独立信贷 Compose。第一次仅在新建空库导入两份上游 SQL，再运行原 bootstrap 创建最小权限源端视图。PowerShell 下可通过管道将 SQL 传给 `docker exec -i … psql`，Git Bash 可直接运行原 Shell 脚本。

```bash
python infra/prepare_loans.py
docker network create --internal financial-loan-bridge
cd extensions/loan-analytics
docker compose -f compose.yaml -f compose.integration.yaml up -d --wait fineract-db warehouse
docker exec -i fineract-bi-fineract-db psql -X -1 -v ON_ERROR_STOP=1 -U root -d fineract_default < warehouse/seed/schema_fineract_source.sql
docker exec -i fineract-bi-fineract-db psql -X -v ON_ERROR_STOP=1 -U root -d fineract_default < warehouse/seed/seed_fineract_source.sql
bash scripts/bootstrap_source.sh
docker compose -f compose.yaml -f compose.integration.yaml up -d --build loan-ingest superset loan-refresh
cd ../..
docker compose -f infra/docker-compose.yaml -f infra/compose.extensions.yaml -f infra/compose.loans.yaml --profile core --profile batch --profile orch --profile gov --profile metrics --profile doris up -d --wait airflow-scheduler trino doris metric-api
```

在主 Airflow 手工触发 `loan_ingestion` 并传 `{"mode":"backfill"}`。成功后启用日常增量。回填和增量共用同一固定命令 runner 和并发锁。卡域事实、Doris 和信贷看板服务就绪后触发 `card_metrics_publish`。

本机 Superset 入口为 `http://127.0.0.1:18088`，指标 API 文档在 `http://127.0.0.1:18000/docs`。用预置合成数据复核实际 HTTP 指标时，执行 `METRIC_API_BASE_URL=http://127.0.0.1:18000 python tests/smoke_metrics.py`。

银行卡看板初始化会创建 `card_analyst` 演示账号，密码由 `infra/prepare_loans.py` 写入信贷项目的本机 `.env`。账号的权限范围是已发布的卡域看板与受控数据集。

### 成熟规则效果验收

本机演练从现有合成数据中选取一个结算日的一笔已确认欺诈和一笔非欺诈授权。专用 replay topic 重复发送两笔授权。Flink 用固定的演练规则版本触发告警，风险落地和 Spark 入仓沿用已有链路。规则效果图单独标注 `[synthetic replay]`，预期两笔去重后的成熟关联，其中一笔已确认欺诈。正式规则版本与阈值不因演练改变。

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic acceptance.mature_auth.v1 --partitions 1 --replication-factor 1
docker exec flink-jobmanager flink run -d -pyfs /opt/flink/jobs/rt_features.py,/opt/flink/jobs/risk_rules.py -py /opt/flink/jobs/card_rule_job.py --mature-demo
python tests/accept_mature_rule_outcomes.py seed-demo
```

确认 `risk_event_landing` 已完成新 checkpoint，运行 `card_risk_to_gold`。执行 `python tests/accept_mature_rule_outcomes.py check-demo`，然后刷新银行卡风险看板资产。演练只在本机合成环境运行。已启动的 `card_mature_outcome_demo` 可在验收结束后从 Flink 停止。

若本次增量未带出已封口的告警，先核对 `s3://lakehouse/landing/risk_events/topic=warehouse.risk_alert.v1/` 中包含本批的 Flink part 文件。可指定该文件执行原有合并逻辑，按事件 ID 幂等写入并保留流式 checkpoint。

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master 'local[2]' /opt/jobs/build_risk_facts.py --replay-alert-file PART_FILENAME
```

### 生产数据复核

需要授权的生产只读 Trino 或签审过的脱敏生产快照。提供权威授权到结算桥表、已成熟的标签、规则事实，以及由数据方独立计算的日级汇总作为对账基准。验收脚本使用 HTTPS 和只读账号，通过 `ACCEPTANCE_TRINO_HOST`、`ACCEPTANCE_TRINO_PORT`、`ACCEPTANCE_TRINO_USER`、`ACCEPTANCE_TRINO_TOKEN` 获取连接配置。此入口验证成熟规则效果的关联口径。手册的其他生产项目按 T01–T20 单独验证。

```bash
python tests/accept_mature_rule_outcomes.py check-production --start YYYY-MM-DD --end YYYY-MM-DD --as-of YYYY-MM-DD --expected approved-aggregates.json
```

基准文件是数组，每行包含 `business_date`、`rule_id`、`linked_alerts` 和 `confirmed_count`。只纳入已过 60 天成熟期且标签已覆盖成熟日期的交易。生产验收过滤合成规则版本及合成生成器推断出的关联，仅输出汇总。对账为空或与基准有差异时退出失败。使用已固定的快照或在数据方约定的发布窗口运行。

### 信贷隔离压测

在已按上述步骤生成信贷 `.env` 的情况下，从 `extensions/loan-analytics` 目录运行。压测仓库仅在本机 15435 端口开放，Kafka 只在压测网络内开放。调节原脚本的阶段、`SOURCES` 和 `KEYS` 时保留各阶段的真值与验收报告。

```bash
export COMPOSE_PROJECT_NAME=financial-loan-loadtest
export COMPOSE_FILE=compose.yaml:../../infra/compose.loan-loadtest.yaml
export LOADTEST_WAREHOUSE_PORT=15435
export WH_CONTAINER=financial-loan-loadtest-warehouse
set -a
. ./.env
set +a
docker compose --profile cdc build kafka-init
docker compose --profile cdc up -d --wait warehouse kafka kafka-init sink
SOURCES=4 KEYS=2000 loadtest/run_stages.sh 1
docker compose --profile cdc stop warehouse kafka sink
```

阶段 1 的原始报告输出至 `extensions/loan-analytics/loadtest/results/stage1-report.json`。该场景独立验证 Fineract 的 Kafka sink，主 Airflow 信贷域仍按配置运行抽取和 dbt。

指标容器启动前会初始化 PostgreSQL 指标库。查询历史定义版本时，在 GET 或 POST 中传 `version`。POST 可指定注册的多个维度和等值过滤，也可传回响应里的完整 `source_versions` 映射以重现 Delta 快照。超过源表保留期的快照无法回放。审核过的定义由镜像中的 `registry.py publish` 录入，`registry.py activate` 选择对外版本及回退版本。管理员在 `metric-registry-init` 服务的环境中运行这两个命令。定期运行 `metric_metadata` 发布版本、哈希、业务术语、所属域和物理血缘。

## 运维与恢复

本机 Prometheus 使用 `monitor` profile，入口为 `http://127.0.0.1:19090`。它采集 Kafka、Flink、Doris、Spark 历史、Airflow、PostgreSQL 和指标接口。先启动所需组件，再启动 `platform-prometheus`。告警阈值可在 `infra/monitoring/financial-alerts.yml` 中配置，组件处于分组停机时可在采集状态中看到不可达项。

使用同一 profile 启动 `platform-grafana`，并保持 Superset 与 Doris 运行。

```bash
docker compose -f infra/docker-compose.yaml -f infra/compose.extensions.yaml --profile monitor up -d platform-grafana
```

- [链路诊断](http://127.0.0.1:13000/d/financial-ops) 默认看最近两小时。先查生效告警和采集状态，再按消费组、主题和作业查看 Kafka 积压、Flink checkpoint、Doris 入库与 Airflow 新鲜度。
- [授权诊断](http://127.0.0.1:13000/d/financial-authorization) 默认使用有合成授权数据的历史区间。可以改变时间范围，比较渠道趋势、迟到率和 p95，并查看按业务日和渠道排序的迟到排行。Grafana 和数据源配置已纳入 Compose，页面使用本机只读查看方式。

Superset 的 Doris 图表依赖 PyMySQL 的 MySQLdb 兼容接口。在部署后用浏览器执行 `python tests/check_financial_dashboards.py`。该检查需安装 Playwright 和 Chromium，或者将 `FINANCIAL_CHROMIUM_EXECUTABLE` 指向本机 Chrome。它逐一验证五张看板的渲染和图表请求。

启用评分与漂移服务后，Prometheus 也会采集降级率和 PSI。模型离线漂移 DAG 默认手工触发，可用 `CARD_ML_DRIFT_SCHEDULE=true` 启用每日调度。

- **Flink** 先查看 checkpoint，再通过管理 API 请求 stop-with-savepoint。轮询到成功后保存返回路径，用 `flink run -d -s <savepoint> -py <job>` 恢复同版本代码，核对 lag、消费起始位点和已落表主键。
- **CDC** 保留 replication slot 和捕获代次。重跑保留同一组 checkpoint，失败微批从原始事件恢复。Kafka 跨分区或损坏事件阻断状态发布，先定位 Bronze 的坐标再修复。变更捕获代次前停旧 writer，保留上次已核验版本。
- **Doris** 检查 `SHOW ROUTINE LOAD` 中的状态、错误数和消费进度。修复加载异常后恢复原 load，核对实际加载的数据。需从头重建时使用独立表和 job 名，核对 Delta 后切换读入口。
- **Delta 与 Airflow** 记录失败运行的任务、业务日期和 Delta 版本。lakeFS 交易发布失败时检查对应分支和质量报告，修正后用同一业务日期重试。跨表只在所有任务通过后发 Dataset。
- **信贷** 从 runner 的持久卷查对应 run ID 日志。修正原因后重跑同一 Airflow 任务，分别核验抽取、dbt 和 Superset 刷新。
- **评分** 评分服务审计卷保留待发记录。Kafka 故障时记录持续落盘并重试，Doris 和 Delta 使用 `decision_id` 幂等。持久化失败返回 503；特征和模型不可用时沿用原降级策略。

CDC 新代次使用 `infra/cdc/bootstrap.py --generation N` 创建独立连接器、slot 和 topic。落地后运行 `card_cdc_stage_generation`，再以 `{"authority":"verify","generation":N}` 执行 `card_source_reconcile`。更换读入口前先切回已核验的 JDBC 快照，停止旧连接器，同时保留旧位点。确认新 slot 活跃且差集为零后，使用 `{"authority":"cdc","generation":N}` 发布当前视图。

扩展服务使用 `python infra/release_financial.py publish RELEASE_SHA` 构建本地镜像并记录 digest。用 `activate RELEASE_SHA` 部署该版本，用 `rollback PREVIOUS_SHA` 切回前一版本。版本文件位于 `data/releases`。Airflow DAG 发布仍使用原有发布和回滚脚本。

### 可选案件反馈

案件使用控制 API 的 `/risk/cases` 路由。相同告警只能建案一次，更新必须携带当前修订号。状态从 OPEN 进入 IN_REVIEW，再选择 CONFIRMED 或 DISMISSED 并提供原因码，最后关闭。启用 CDC 时先运行 `infra/init_infra.py` 创建 topic，再执行以下命令。

```bash
docker exec fraud-control-api-1 python bootstrap_cases.py
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/cdc_landing.py --cases
```

`risk_case_open_from_alerts` 可按业务日自动建案，`risk_case_feedback_to_gold` 将事件写入 `gold.fact_case_feedback_event`。演示判定标记为 `synthetic_case_review`，训练标签继续来自成熟的争议数据。

## 可选模型能力

手工触发 `dp3_gold_to_features` 生成批特征。需要随 Gold 自动更新时，以 `CARD_ML_FEATURE_SCHEDULE=true` 启动 Airflow。按原流程回放历史实时特征，使用 `ml-local` profile 运行 `ml/tools/train_local.py`。详见 [特征库](../ml-platform/feature_store.md) 和 [训练流程](../ml-platform/ml_training.md)。

本机验收复用训练镜像中的预测依赖。训练登记完成且 MLflow 已启动时，在项目根目录运行以下命令。示例固定模型版本 1，仅在环回地址开放 HTTP。

```bash
MLFLOW_TRACKING_URI=http://127.0.0.1:5000 python services/predictor/fetch_model.py --version 1
docker run -d --name fraud-optional-predictor --network fraud_default \
  -p 127.0.0.1:18003:8080 \
  --mount "type=bind,source=$PWD/services/predictor/model,target=/models,readonly" \
  --mount "type=bind,source=$PWD/services/predictor,target=/predictor,readonly" \
  --entrypoint /opt/venvs/feast/bin/python fraud/ml-standalone:1 /predictor/standalone.py
curl --fail http://127.0.0.1:18003/v1/models/card-fraud
python tests/smoke_scoring_model.py
```

评分复验需要安装 `services/scoring_api/requirements.txt`、`confluent-kafka`，并让本机 Feast 注册库、Redis 和 Kafka 可达。验收脚本读取 `infra/.env` 的本机配置。
