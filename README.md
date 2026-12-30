# 金融实时湖仓与风险数据平台

**400 笔授权，399 笔结算。少的那一笔去了哪里？**

在一次合成业务日回放中，Kafka 收到 406 条授权消息。去重后，Doris 实时明细与 Delta 离线事实逐笔匹配 400 笔，共 196,249,000 VND。当天有 1 笔 494,000 VND 的交易发生冲正，因此结算表保留 399 笔，共 195,755,000 VND。

这个项目让你从看板上的差额一路查到交易状态、来源位点和发布版本。仓库包含合成数据生成器、批流处理作业、信贷数仓、调度与治理配置、查询接口、业务看板和验收脚本。**本地复现使用合成数据，无需取得真实银行卡或贷款记录。**

[运行清算示例](#运行清算示例) · [部署平台](#部署平台) · [打开看板](#打开看板) · [核对验收结果](#核对验收结果) · [部署与恢复手册](docs/runbooks/financial-platform.md)

## 运行清算示例

只需 Python 3.12 和 Git。下面的命令在 Bash、Git Bash 和 PowerShell 中均可运行。

```bash
git clone https://github.com/Veilfstar/financial-realtime-data-platform.git
cd financial-realtime-data-platform
python -c "from datetime import date, timedelta, timezone; from generator.clearing import replay, scenario; events = scenario(date(2026, 1, 1)); rows = replay(events, cutoff_hour=4, zone=timezone(timedelta(hours=7))); print(len(events), len(rows), sum(row['delta_vnd'] for row in rows))"
```

预期输出为 `7 6 75000`。七条输入含一次重复投递，最终产生六条有效事件。这个小样例独立于上面的 400 笔授权批次，用来验证分批扣款、跨日冲正和重复投递。

| 付款 | 业务日 1 | 业务日 2 | 最终净额 |
| --- | ---: | ---: | ---: |
| 分批扣款 | 授权 100,000，分两次扣款 60,000 和 40,000 | 冲正 25,000 | 75,000 VND |
| 无授权强制扣款 | 扣款 50,000 | 全额冲正 50,000 | 0 VND |

业务日按 UTC+7 的凌晨 4 点切换。统计净流量时累加 `delta_vnd`，每条记录的 `net_vnd` 表示该笔付款在事件后的余额，不能逐行相加。完整平台使用同一套[清算逻辑](pipelines/spark/clearing_ledger.py)，按批次重跑时只替换目标分区。

## 数据如何流动

```mermaid
flowchart LR
    A[合成交易与客户数据] --> B[PostgreSQL 与日批文件]
    B --> C[Debezium]
    C --> K[Kafka]
    A -->|授权与应用事件| K
    K --> F[Flink]
    F -->|标准事件与窗口| W[Kafka 输出主题]
    W -->|Routine Load| D[Doris]
    F -->|带分区和位点的落地文件| S[Spark]
    B --> S
    S --> L[Delta Bronze / Silver]
    L --> G[dbt 与 Spark Gold]
    G --> T[Trino]
    P[信贷 PostgreSQL] --> M[信贷 dbt 集市]
    M -. 可选快照 .-> G
    D --> Q[指标 API 与 Superset]
    T --> Q
    M --> Q
```

Airflow 编排作业、质量检查、数据发布和补跑。DataHub 记录血缘与指标定义。Grafana 展示运行状态，帮助定位数据停在哪个环节。

| 业务问题 | 平台如何处理 | 追查入口 |
| --- | --- | --- |
| 同一笔授权被重复投递怎么办？ | 按授权 ID 去重，保留首次接收信息、最后接收时间和 Kafka 来源位点 | [实时标准化](pipelines/flink/warehouse_events.py) · [Silver 合并](pipelines/spark/build_event_silver.py) |
| 两侧笔数相同就能通过对账吗？ | 先比较分区行数和位点范围，再逐笔核对授权 ID、金额、渠道、卡、商户、分区及位点 | [对账实现](pipelines/airflow/dags/authorization_checks.py) |
| 授权与结算的金额或时间不一致怎么办？ | 精确关联单独保留。容差候选、多候选、共享授权和未匹配交易进入复核表，不自动确认为结算 | [结算复核模型](pipelines/dbt/models/gold/settlement_review.sql) |
| 风险告警是否最终确认为欺诈？ | 关联授权、结算、规则命中和成熟标签，案件反馈回流湖仓。特征回读按实际事件时间核对 | [案件与控制服务](platform_control/api/) · [特征校验](ml/tools/check_online.py) |
| 今天逾期清零，看板会不会仍显示昨天？ | 先按用户范围过滤，再按租户和数据源取最新可见日期，保留零值 | [信贷数据集](extensions/loan-analytics/superset/datasets/) |
| 能否同时分析卡交易和贷款组合？ | 三个信贷集市可在一次 Delta 提交中发布，按日展示卡交易量与指定币种的贷款余额。没有统一客户键时不推断个人关联 | [信贷快照](pipelines/spark/loan_snapshot.py) · [联合查询](pipelines/dbt/analyses/card_loan_daily.sql) |

## 部署平台

建议使用 Linux 容器模式的 Docker Compose v2。以下步骤从仓库根目录执行。共享开发机建议分批启动，先验证数据源和一条处理链路，再增加治理、信贷及可选特征任务。

### 1. 准备环境并运行回归测试

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m pytest -q tests extensions/loan-analytics/tests/unit/superset
```

Windows PowerShell 用 `.\.venv\Scripts\Activate.ps1` 激活环境。也可以直接用 `.\.venv\Scripts\python.exe` 执行 Python 命令。只运行平台时可安装 `requirements.txt`。测试检查核心逻辑和看板配置，容器联调单独执行。

### 2. 初始化银行卡数据

```bash
python infra/make_env.py
docker compose -f infra/docker-compose.yaml --profile core up -d --wait
python infra/init_infra.py
python generator/generate.py --scale 0.05
python generator/check_data.py
python generator/source_manifest.py --out data/validation/card-source-manifest.json
python generator/load_source.py --part core_banking
python generator/load_source.py --part exports
```

这一步准备核心服务、源表和日批文件。`--scale 0.05` 是快速验证规模，验收报告中的历史笔数取决于具体回放批次。

### 3. 按目标启动后续服务

| 顺序 | 运行手册 | 完成标志 |
| --- | --- | --- |
| ① | [初始化 lakeFS、Spark、dbt 和流处理](docs/runbooks/financial-platform.md#启动卡域核心链路) | 可以查询 Gold 结算事实，Flink 有完成的检查点 |
| ② | [配置 CDC 与 Doris](docs/runbooks/financial-platform.md#cdc-和-doris) | 连接器正常运行，Doris 加载任务持续消费 |
| ③ | [接入信贷和 Superset](docs/runbooks/financial-platform.md#信贷与-superset) | 三个信贷集市可查询，银行卡和信贷看板均已注册 |
| ④ | [启用持续调度](docs/runbooks/financial-platform.md#启用持续调度) | 从 Airflow 核对任务状态、业务日期和下游发布记录 |
| ⑤ | [按需开启治理、清算与物理快照](docs/runbooks/financial-platform.md#发布和服务开关) | 版本、清算分区和质量结果均可回读 |

在 Airflow 初始化完成后，运行 `python infra/schedule_financial.py status --governance --loan-snapshot --clearing --maintenance` 查看调度状态。`enable` 会同时启用核心任务。只想试跑一个任务时，可在 Airflow 页面单独触发。

## 打开看板

以下地址对应本机部署。先启动对应服务，再打开链接。

| 入口 | 用途 | 本地账号或凭据 |
| --- | --- | --- |
| [Superset](http://127.0.0.1:18088) | 银行卡交易、规则效果、贷款组合、逾期和还款行为 | 卡域演示账号 `card_analyst`，密码见 `extensions/loan-analytics/.env` 中的 `SUPERSET_CARD_ANALYST_PASSWORD` |
| [Grafana 链路诊断](http://127.0.0.1:13000/d/financial-ops) · [授权诊断](http://127.0.0.1:13000/d/financial-authorization) | Kafka 积压、检查点、加载状态、延迟渠道 | `admin`，密码见 `infra/.env` 中的 `GRAFANA_ADMIN_PASSWORD` |
| [Airflow](http://127.0.0.1:8082) | 查看运行日志、重试及补跑 | `admin`，密码见 `infra/.env` 中的 `AIRFLOW_ADMIN_PASSWORD` |
| [Flink](http://127.0.0.1:8088) · [DataHub](http://127.0.0.1:9002) | 查看作业状态、表血缘和质量记录 | 见[服务和凭据](docs/runbooks/financial-platform.md#服务和凭据) |
| [指标 API](http://127.0.0.1:18000/docs) · [控制 API](http://127.0.0.1:18001/docs) | 查询指标、查看发布清单、提交补跑、处理案件 | 按域和读写权限使用本机生成的令牌，或配置 JWT |

**排查建议**　如果看板上授权量突然下降，先在 Grafana 查看 Kafka 消费滞后和 Doris 加载状态，再到 Airflow 查看 `reconcile_realtime_daily` 的分区差异。确认授权明细齐全后，再用 `gold.settlement_review` 判断冲正、跨日或关联异常。

## 发布、回放与资源选择

- **指标版本**　Trino 指标默认按业务日读取已发布的 Delta 版本。区间有未发布日期时返回 HTTP 409。显式设置 `allow_provisional=true` 可用于诊断，需检查响应点的 `is_provisional`。
- **看板口径**　[指标定义](services/metric_api/metrics.json)与[看板公式](services/metric_api/bi_projections.json)共同生成 Superset 配置。修改后执行 `python infra/render_card_metrics.py`。可用 `BI_VERIFY_REGISTRY=true` 在 Airflow 刷新前核对九个共享指标的定义哈希。
- **物理快照**　启用 `CONTROL_PUBLICATION_ENABLED` 和 `DP2_PHYSICAL_RELEASE` 后，平台复制两张 Silver 和十张 Gold 表，校验通过后在事务中发布统一清单。通过 `GET /snapshots/{business_date}` 读取同一批次。完整复制增加存储开销，默认关闭。直接读工作表的查询不受快照入口保护。
- **精简运行**　[合并落地模式](docs/runbooks/financial-platform.md#合并落地)把五路落地放进一个 Flink 作业。新装环境还可使用[共享元数据实例](docs/runbooks/financial-platform.md#信贷副本与精简部署)。原有数据库卷不会自动迁移。
- **模型能力**　规则、对账和经营分析可独立运行。特征物化、漂移报告及训练预测按需启用，详见[可选模型能力](docs/runbooks/financial-platform.md#可选模型能力)。

## 核对验收结果

来自[分批验收记录](docs/financial-validation.md)的结果按验证范围列出。历史联调数据与当前回归测试分别统计。

| 验收范围 | 结果 |
| --- | --- |
| 当前代码回归 | 100 项测试通过，覆盖数据处理、权限、版本、清算、Superset 配置和持续运行验收逻辑 |
| 容器内任务解析 | Airflow 解析 24 个 DAG，核对 10 个任务清单，无导入错误 |
| 清算补跑 | 两个批次再重跑第一批，保留 12 条唯一事件、3 个业务日，净额 150,000 VND |
| 物理快照与事务 | 两张样例表验证固定读取和冲突重试。临时 PostgreSQL 验证提交前不可见、失败回滚与历史版本查询 |
| 历史业务日联调 | 400 笔授权逐笔匹配，排除 1 笔冲正后结算 399 笔，37 项 dbt 检查通过 |
| 历史 BI 与治理联调 | Superset 的 5 张看板、54 个图表成功渲染，Grafana 执行 24 个数据源查询，DataHub 回读 170 项质量结果 |

**仍待验证**　最近一次持续运行预检发现 23 个服务未就绪，一小时计时尚未开始。十二张表的物理快照仍需整批联调，更新后的看板尚需浏览器复验。当前保留 Trino 读取 Delta 历史版本，Doris 负责实时查询。

服务就绪后可运行 `python infra/soak_financial.py --minutes 60` 记录持续运行结果。浏览器验收使用 `python tests/check_financial_dashboards.py`，准备步骤见[运维与恢复](docs/runbooks/financial-platform.md#运维与恢复)。

## 源码导航

| 目录 | 内容 |
| --- | --- |
| [generator](generator/) · [contracts](contracts/) | 合成数据、回放、事件与表契约 |
| [pipelines](pipelines/) | Flink、Spark、dbt 模型和 Airflow DAG |
| [services](services/) · [platform_control](platform_control/) | 指标查询、控制接口、案件审计和发布记录 |
| [extensions/loan-analytics](extensions/loan-analytics/) | 信贷采集、数据集市、行级权限和 Superset 看板 |
| [infra](infra/) · [持续集成](.github/workflows/financial-ci.yml) | Compose、环境初始化、监控、发布和回归检查 |
| [数据字典](docs/financial-data-contracts.md) · [运行手册](docs/runbooks/financial-platform.md) · [验收报告](docs/financial-validation.md) | 指标口径、故障恢复和验证依据 |
