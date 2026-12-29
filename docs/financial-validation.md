# 金融平台验收状态

验收依据是合成数据和实际运行记录。此文件按已执行的范围记录证据，供复跑与复核。

| 范围 | 已有证据 |
|---|---|
| T01 数据生成 | 固定 seed 42、scale 0.05。生成 408,172 条交易、406,199 条授权、240,286 条 APP 事件。原 `check_data.py` 的检查全部通过。校验清单见 `data/validation/card-source-manifest.json`。 |
| 源接入 | PostgreSQL 中有 9,670 个客户版本、5,000 个账户、6,514 张卡、450 个商户、1,532 条争议。SeaweedFS 已加载 1,019 个交易导出文件。 |
| T02、T03 离线去重、SCD2 | Spark Bronze 导入 408,172 条交易，Silver 有 400,157 条交易和 9,670 个客户版本。dbt 金层 10 个模型和 33 项数据测试全部通过，含 SCD2、交易对账与授权对账。见 `data/validation/card-dbt.log`。 |
| T04 Schema 演进 | 71,455 条历史交易使用兼容默认值，328,702 条新交易保存新字段，两组新字段合计空值为 0。实时链路将无效授权写入 DLQ，仅保存来源坐标与错误码。见 `data/validation/schema-evolution-smoke.log`、`invalid-schema-dlq.log`。 |
| T07 实时输入与窗口 | 两路 Spark Bronze 各落地 20,000 条。回放 7,000 条授权，其中 6,894 条唯一；去重与迟到处理后 6,891 个窗口均匹配真值，基线侧输出 134 条迟到事件。APP 回放 14,000 条，CEP 的三类模式与 66 条预期一致。见 `data/validation/flink-window-resume.log`、`flink-cep-resume.log`。 |
| Doris 实际加载 | 四个 Routine Load 作业处于 RUNNING。授权消息 20,000 条去重后为 19,702 笔，APP 20,000 条，两个加载均没有坏记录。 |
| T11 指标与 BI | 指标 API 经本机 18000 端口读到 Trino、Doris、PostgreSQL 的数据。三个业务日的 Doris 与 Delta 授权笔数一致，双向跨域请求均被拒绝。Superset 当前注册 5 张看板与 54 个图表，抽查同一业务日期的 390 笔结算与 395 笔授权，同 API 一致。见 `data/validation/metric-http-proof.log`、`superset-metric-proof.log`、`card-bi-expanded-proof.log`。 |
| 信贷源与回填复现 | 原 schema、种子和只读兼容视图在独立 Fineract 源库执行成功，包含 80 个客户与 144 笔贷款。执行服务完成原抽取、dbt 回填和 101 项数据测试，随后生成 dbt catalog。 |
| Compose 与启动 | 主栈、扩展栈和信贷 overlay 的 Compose 语法验证通过。Doris 和 Connect 容器也已达到健康状态。 |
| 接入与规则单测 | 新增测试 5 项通过，Fineract 原控制面契约及连接器测试 62 项通过。 |
| T05 lakeFS 发布门禁 | Airflow 的真任务读到故意注入的空金额，45 条期望中只失败预期的 1 条。main 提交保持原值，失败运行的 Dataset 事件数为 0。 |
| T06 真实 Dataset 调度 | 2026-10-15 的 DP1 发布成功后，DP2 Silver 和 DP2 Gold 由 Dataset 自动触发并成功。开启特征订阅的演练中，DP3 也自动完成。质量指标 API 返回正常批次 45/45、故障批次 44/45。 |
| T08 CDC 最终对账 | 恢复后五张表的行级差集均为 0，包含复合键和删除夹具。锁定参考表后完成 CDC authority 切换，金层再构建通过 11 个模型和 36 项测试。 |
| T09 CDC 恢复 | 停止 Connect 后 Airflow 健康任务失败，恢复同一容器后原 connector、任务与 slot 检查通过。Spark 重新消费并逐表对账，五张表双向差集均为 0。见 `data/validation/cdc-writer-outage.log`、`cdc-writer-recovery.log`、`spark-restart-proof.log`。 |
| T10 Doris 恢复 | 暂停授权加载时提交两条相同 Kafka 消息，恢复前查到 0 条，恢复原位点后查到 1 条。项目 Kafka 重启后同一测试通过，三个历史日的指标也通过复核。见 `data/validation/broker-recovery.log`、`broker-recovery-metrics.log`。 |
| T12 DataHub | Airflow 已发布 PostgreSQL、Kafka、dbt 和信贷目录。GMS 回读了 PostgreSQL → CDC Kafka、Kafka → 标准 topic → Doris 的实际血缘及技术所有者。合并银行卡和信贷发布后回读 170 项成功质量结果。DataHub 界面登录入口返回 200。见 `data/validation/datahub-api-proof.log`、`datahub-restart-proof.log`。 |
| T13 Flink 规则 | 11 笔不同授权和 1 次重复输入留下 11 笔明细，触发 1 条大额、1 条消费偏离、5 条小额密集和 2 条高频告警，与夹具预期一致。 |
| T14 评分与审计 | 可选评分回归和审计测试共 118 项通过。实际评分读取 Feast/Redis 特征、请求固定版本预测，并从 Kafka 回读审计。Kafka 故障演练验证超时降级、队列落盘和恢复后投递。Delta 回读 1 条去重决策、146 条去重告警。见 `data/validation/optional-model-scoring-proof.log`、`scoring-kafka-recovery.log`、`risk-delta-proof.log`。 |
| T15 批特征 | 原 Spark 特征任务对 500 行样本完成独立重算，无当日数据泄漏。运行容器验证默认仅手工触发该特征 DAG。见 `data/validation/default-schedule-proof.log`。 |
| T16、T17 信贷 | 两次增量确认同一夹具先新增后软删除，三个 mart 的增量与全量签名完全一致，原权限测试 76 项通过。统一 Airflow 已执行增量、dbt、Superset 刷新、DataHub 元数据写入与 mart 发布。见 `data/validation/loan-final-airflow.log`。 |
| T18 Flink 管理 | 管理 API 实际完成停止、写 savepoint 和恢复。只读角色操作被拒绝，同一请求键重复提交仍对应同一个恢复作业。修正 Flink 作业详情缓存导致的恢复状态滞后后，重新执行整条链路通过。见 `data/validation/flink-management-final.log`。 |
| T19 初始延迟实测 | 独立合成压测 240 条，Kafka 确认约 100.38 条/秒，Doris 可查询延迟 p50 4.921 秒、p95 6.000 秒、p99 6.109 秒，查询轮询间隔 0.2 秒。 |
| T20 跨组件恢复 | Docker 引擎重启并保留卷后，从已提交位点启动 Flink，四个主作业再次完成 checkpoint。Airflow 对账任务逐行匹配 2024-01-02 的 395 笔授权及 233,771,000 VND，三个历史日和信贷指标通过 API 复核。Spark 重新回读 Delta 与 CDC，DataHub 回读持久化元数据。见 `data/validation/restart-reconcile-daily.log`、`engine-recovery-metrics.log`、`spark-restart-proof.log`。 |
| 本地发布与回滚 | 原 `test_release.sh` 在运行的 Airflow 镜像中验证安装、切换、重复安装、回滚及清理旧版本。扩展单测与 Compose 配置校验通过。见 `data/validation/release-rollback-smoke.log`。 |

## 本机验收范围

Docker Desktop 在多个服务同时启动时返回过 HTTP 500，保留数据卷重启后按批处理、治理、实时和 BI 分组验证。本地发布回滚使用隔离目录执行，远程 CI、制品发布与生产部署未执行。运行日志保存在 `data/validation`。

四张参考表由审核后的 CDC 当前态服务，客户敏感字段仍走受控快照。切换、回退和 CDC writer 共用 PostgreSQL 锁。模型训练与预测保留为可选演示，平台权限与可靠性已通过评分回归、降级与审计重放测试验证。

## 手册缺项补齐后的增量证据

| 工作 | 已验证证据 |
|---|---|
| 指标定义版本库 | 已在既有 PostgreSQL 卷迁移并保留原查询，实际 HTTP 目录返回 14 条卡域定义，多维 POST 返回 44 组数据。回滚事务实测重复版本不能改写、可激活新版本及回切。见 `metric-registry-http.log`、`metric-versioned-post.log`、`metric-registry-rollback.log`。 |
| Doris 当前维表 | 连续两次从固定 Delta 版本 2 同步。随后由 Airflow 任务从版本 3 同步，逐行核验 6,514 张卡和 451 个商户后原子替换。见 `doris-dimension-sync.log`、`doris-dimensions-airflow-final.log`。 |
| 卡域 BI | 交易看板 8 图、风险看板 6 图。首次验收时，按规则关联的成熟结果为 0 行。补充合成回放后，2024-01-02 的专用演练规则关联 2 笔成熟交易，其中确认欺诈 1 笔，Superset 实际数据集返回 50%。见 `card-bi-expanded-proof.log`、`mature-rule-superset-proof.log`。 |
| 看板权限 | Superset 实际权限查询允许银行卡分析员访问 8 个卡域数据集，拒绝访问 6 个信贷数据集，两个卡域看板共 14 个图表具备口径版本及数据更新说明。见 `card-bi-role-proof.log`。 |
| 实时风险窗口 | 实际 Kafka 输入包含 1 条重复和 1 条乱序记录，Doris 同一窗口保留最新累计结果 3 笔、60,000 VND。见 `flink-risk-window-proof.log`。 |
| 指标元数据 | DataHub 回读结算、授权和 PAR30 的物理输入及定义哈希。Airflow 实际执行指标术语和业务域发布。见 `metric-lineage-expanded-proof.log`、`metric-glossary-proof.log`。 |
| 控制操作 | HTTP 验证读角色不能发布规则，已有银行卡 CDC 可按契约注册。Airflow 补跑键可重放，使用同一键提交另一业务日期返回 409。见 `control-operations-proof.log`。 |
| 标准数据与持续回放 | 标准生成 8,159,516 条交易、8,119,499 条授权、4,822,745 条 APP 事件，原始校验通过。独立 Kafka → Flink → Doris 回放 6,000 条，确认速率 150 条/秒，查见延迟 p50 4.047 秒、p95 6.531 秒、p99 6.937 秒。见 `card-standard-manifest.json`、`card-standard-check.log`、`realtime-sustained-benchmark.log`、`realtime-sustained-resources.log`。 |
| CDC 代次切换 | 第二代独立 slot、topic 和 Delta 状态完成快照。五张表的双向差集均为 0，随后实际从第一代切到第二代，再按原 slot 回退第一代。见 `cdc-generation-shadow-isolated.log`、`cdc-generation-cutover-rollback.log`。 |
| 补跑、权限与发布 | 控制 API 提交的 2024-01-02 对账逐行匹配 395 笔、233,771,000 VND。Trino 实测拒绝直接访问客户敏感字段和写操作。本地扩展制品切换、回退、再次部署均核对镜像 digest。见 `control-dated-replay-match.log`、`trino-readonly-proof.log`、`extension-release-switch-proof.log`。 |
| 监控和风控回归 | Prometheus 的 Flink、Kafka、Doris、PostgreSQL、Airflow、Spark 实际采集均成功，配置检查和告警用例通过。可选评分的 118 项测试通过，覆盖率 99.01%。见 `monitoring-live-final.log`、`monitoring-alert-test.log`、`scoring-shadow-regression-final.log`。 |
| 质量与发布记录 | Bronze 记录实际 lakeFS 主分支提交，Silver 记录 2 张表版本，Gold 记录 5 张表版本及 17 项 GE 检查、0 项失败，检查报告保存在 S3。信贷主 Airflow 实际发布 mart 并记录加载时间。见 `bronze-silver-publication-readback.log`、`gold-control-publication-proof.log`、`loan-publication-final.log`。 |
| 可选案件反馈 | 用 Doris 中真实已有的合成告警建案。重复建案返回相同案件，读角色写入返回 403。PostgreSQL → Kafka → Flink → Delta 实际落地，重复 Spark 入仓后仍只看到按修订排序的 4 个状态事件。见 `case-review-api-proof.log`、`case-review-delta-proof.log`、`case-review-fact-readback.log`。 |
| 可选模型 | 复用原训练和评估，登记 MLflow 第 1 版并固定版本部署本机预测。模型测试集 23,352 行，PR-AUC 0.00708，逻辑回归基线为 0.00773。仅设置 challenger 别名。模型结果适用于该合成数据演练。见 `optional-model-evaluation.json`、`optional-model-prediction-proof.log`、`optional-model-scoring-proof.log`。 |
| 信贷隔离负载 | 原 Fineract 生成及校验脚本阶段 1 实发 10,000 个合成事件，含 77 条重复、112 条乱序及 35 条删除；4 个源全部对账通过，差异 0，端到端吞吐约 1,411 事件/秒，贷款交易 p95 1.158 秒。镜像复用本机 Java 17，负载及 sink 代码使用原项目构建产物。见 `loan-loadtest-stage1.log`、`stage1-report.json`、`stage1-truth.json`。 |
| 收尾恢复 | SeaweedFS 意外退出导致 Trino 无法访问 Delta 文件。保留卷重启后，三个业务日的交易、授权和信贷指标重检通过。Compose 已启用 SeaweedFS 自动重启。见 `metric-api-last-check.log`。 |

## 实施清单定位

| 手册工作项 | 实现与运行记录 |
|---|---|
| E00–E04 | 本地来源校验记录、`card-source-manifest.json`、`card-dbt.log`、`flink-window-resume.log`、`wap-failed-run.log`、`wap-valid-run.log` |
| E05–E09 | `schema-evolution-smoke.log`、`cdc-generation-cutover-rollback.log`、`doris-dimensions-airflow-final.log`、`flink-risk-window-proof.log`、`broker-recovery-metrics.log` |
| E10–E14 | `metric-versioned-post.log`、`card-bi-expanded-proof.log`、`optional-model-scoring-proof.log`、`rule-smoke-v3.log`、`risk-delta-proof.log` |
| E15–E17 | `loan-publication-final.log`、`metric-glossary-proof.log`、`control-dated-replay-match.log`、`monitoring-live-final.log` |
| E18、案件可选项 | `realtime-sustained-benchmark.log`、`restart-reconcile-daily.log`、`final-service-activation.log`、`case-review-fact-readback.log` |

验收日志位于项目的 `data/validation`。最终本机扩展版本的标识保存在 `extension-release-delivery-id.txt`，对应镜像摘要和 Compose 配置摘要保存在 `data/releases/<标识>/manifest.json`。

2026-11-28 补充验收使用专用合成回放 topic。Flink 接收重复输入并落地 2 条不同告警。首次增量运行后未查到该批结果，通过 Spark 的单文件重放选项按原事件 ID 合并并保留既有 checkpoint。Trino 与 Superset 已核对该批的成熟关联结果。见 `mature-rule-demo-seed.log`、`mature-rule-landing-proof.log`、`mature-rule-delta-replay.log`、`mature-rule-reconciliation.log`。生产只读数据与独立对账基准当前均未提供，生产数据验收待验证。

看板显示修复复验了实际浏览器请求。Superset 4.1.1 通过 PyMySQL 执行 Doris 查询时，结果类型映射仍使用 MySQLdb。加载兼容接口后，五张看板的 54 个图表均渲染并返回成功。交易汇总压缩为一行，趋势默认按周显示。详见 `bi-browser-after.log`。

Grafana 链路诊断和授权诊断的 24 个实际数据源查询已执行。授权默认区间共 19,702 笔，迟到 335 笔（1.70%）。2024-01-15 的 POS 渠道 76 笔中有 16 笔超过 60 秒（21.05%）。所有比例都是本机合成数据结果。详见 `grafana-panel-query-proof.log`、`grafana-data-findings.log`。

本机启用了 19 个 DAG，保留独立的 CDC 代次切换和对账验证手工入口。目录元数据、指标元数据、每日信贷、CDC 健康检查、银行卡实时事实入仓、案件建案和漂移报告已有定时运行成功记录。DataHub 回读了源、Kafka、Doris 的物理血缘和 170 项成功质量结果。历史业务日 2026-10-15 通过质量门禁，触发了新的 Silver Dataset 运行。2024-01-02 的案件复验处理了 3 条合成告警。漂移任务复用了 2,650 笔成熟样本，仅生成报告。详见 `schedules-enabled.log`、`schedules-run-evidence.log`、`schedules-datahub-proof.log`、`schedules-drift-proof.log` 和 `schedules-case-opening-proof.log`。

最初定时批次因缺少对应业务日的结算导出而等待，历史回放单独验收。Docker Desktop 分批运行，其他项目服务保持原管理范围。

2026-11-29 恢复后从 Airflow 元数据库读回上一轮的成功记录。Silver 确由 Dataset 自动完成，CDC 应用与巡检、授权/APP 入仓、风险事实及案件反馈均有 scheduled 成功记录。Trino 回读 4 条案件反馈事件和 5,698 条风险告警。首次 Gold 发布前的 dbt 因 Docker 中断丢失 Spark 执行器。dbt 已限制使用两核，数仓主链在单槽 Spark 池中优先运行。见 `schedules-feedback-readback.log`。

Gold 重试后 dbt 37 项全部通过，质量门禁发布成功。Dataset 自动触发 Doris 当前维表、银行卡指标发布和 DP3 批特征发布，三者均成功。Feast 随特征发布自动启动，物化及 Redis 抽样回读成功。2026-10-15 的 200 张活跃卡均未发现缺失、值不一致或过期。启用状态经 Docker 重启仍然保留。见 `schedules-batch-completion.log`、`schedules-feast-readback.log`、`schedules-enabled-restart-proof.log`。

实时阶段独立启动授权、APP、标准事件、风控规则和窗口五个作业，五个均完成 Flink checkpoint，Airflow 实时巡检成功。巡检后恢复 Spark 任务池槽数为 1，继续接受自动批任务。见 `schedules-flink-checkpoints.log`、`schedules-flink-airflow-proof.log`、`schedules-final-ready.log`。

2026-11-29 北京时间 10:00–14:10，五个核心 Flink 作业与批处理并行运行，实时巡检和 CDC 应用各成功 26 次，授权入仓、风险入仓、案件反馈各成功 5 次。此窗口 CDC 对账因 Connect 停止而失败。恢复 Connect 后，原连接器和任务均处于 RUNNING，下一轮定时对账成功。已在 Compose 和当前容器上配置 Connect 自动重启。随后四个补充流作业也启动并各自完成至少 24 次 checkpoint。实时巡检代码已覆盖全部九个作业。见 `schedules-parallel-observation.log`、`schedules-nine-flink-jobs.log`、`schedules-fresh-daily-run-proof.log`。

2026-11-28 业务日已有新的合成结算导出，文件分区为 `transactions/export_date=2026-11-29/`，共 408 行，包含 400 笔唯一交易。Kafka 确认 406 条授权消息，Doris 授权指标读到 400 笔。源文件按授权 ID 去重后金额为 196,249,000 VND。原定时 DP1 自动从传感器等待恢复，DAG 成功并触发 Silver Dataset 运行。Silver 的构建、质量检查和发布随后全部成功，并在北京时间 14:30 自动触发 Gold。见 `schedules-fresh-synthetic-delivery.log`、`schedules-fresh-daily-run-proof.log`。

恢复窗口内，Trino 尚未查到该日 Delta 授权事实，Doris 已有记录。日对账增加可释放执行槽的最长 16 小时等待，本地测试通过两侧到达的四种组合。Docker 后端再次返回 HTTP 500/502，虚拟机日志在北京时间 14:38 记录多个 `dev loop1` 读取 I/O 错误。经授权重启一次 Docker Desktop，保留已有数据卷，先恢复批处理与查询服务。见 `schedules-docker-storage-proof.log`。

原 Gold 运行恢复并成功发布，dbt 37 项全通过。Trino 回读 399 笔已结算交易，金额 195,755,000 VND，与原始文件去重、排除 1 笔冲正后相同。Doris 维表和 DP3 特征随该次 Gold 的 Dataset 自动发布。Flink 已提交文件回读 406 条原始授权，原定时小时任务随后发布了 Delta 授权事实。重试 11 月 28 日的原定时对账时，新传感器两次释放执行槽等待 Delta，第三次通过。正式对账逐笔核对 400 笔，合计 196,249,000 VND，授权 ID、金额和渠道全部匹配。见 `schedules-fresh-gold-dbt.log`、`schedules-fresh-gold-readback.log`、`schedules-fresh-auth-landing.log`、`schedules-fresh-reconcile-and-feast.log`。

恢复 Superset 刷新服务和 Feast 注册库后，仅重试该业务日失败的刷新与物化任务。两条原 Dataset 运行最终成功。Feast 实际抽查当日 200 张活跃卡，缺失、值不符和过期均为 0。指标 API 回读 399 笔已结算交易和 400 笔授权。Airflow 元数据库记录该批次九条核心及下游运行最终成功。见 `schedules-fresh-feature-bi-proof.log`、`schedules-fresh-metric-api.log`、`schedules-fresh-chain-final.log`。

北京时间 20:00，新版 Airflow 定时巡检成功，九个已恢复的 Flink 作业均有成功 checkpoint，五个 Doris Routine Load 均为 RUNNING。CDC 定时对账同轮成功，19 个 DAG 保持启用。Airflow、Grafana、Superset 和 DataHub 入口响应 HTTP 200。此轮仍采用分批恢复，结论覆盖本机合成数据。共享 Docker 后端的长期稳定性及生产数据仍待独立验收。见 `schedules-post-restart-nine-job-health.log`、`schedules-post-restart-active-runs.log`。

## 生产数据与共享 Docker 复验

| 验收项 | 结论 | 实际证据 |
|---|---|---|
| 生产数据 | 预检阻塞 | 当前环境未配置 `ACCEPTANCE_TRINO_HOST`、`ACCEPTANCE_TRINO_USER`、`ACCEPTANCE_TRINO_TOKEN`，也未找到数据方批准的独立汇总基准。`check-production` 的参数预检拒绝缺少 `--expected` 的命令，未连接生产。生产只读源或获批脱敏快照及独立汇总基准到位后再执行。 |
| 共享 Docker 连续运行 | 未通过 | 北京时间 20:00:06 巡检成功，20:04:29 Docker 虚拟机重复出现 `loop1` 读取 I/O 错误。相同设备和扇区在当天重启前已有读错误。Docker API 随后返回 500，20:10–20:11 的 Airflow、Flink、Grafana、Superset 本机探测均超时。故障已打断连续可用性，现有区间无法用于声称完整的调度成功率。见 `schedules-stability-docker-io.log`、`schedules-stability-http.log`。 |

## 增量优化验收

本轮使用合成样本和独立临时容器，未切换常驻环境。

| 检查 | 实测结果 |
| --- | --- |
| Spark 与 Delta | 两个批次再补跑首批，12 行、12 个事件 ID、3 个业务日，净额 150,000 VND。见 tests/smoke_clearing_delta.py。 |
| 信贷副本 | 三个样本集市两次提交后共 3 行，历史记录 2 条。见 tests/smoke_loan_delta.py。 |
| PostgreSQL | 5 个逻辑库各自可连接，Airflow 用户跨库访问 DataHub 被拒绝。 |
| 控制服务 | 14 次连接申请复用一条数据库连接，未认证请求和只读写入被拒绝。见 tests/smoke_control_pool.py。 |
| Airflow 2.10.5 | 解析 24 个 DAG，检查 10 个任务清单，无导入错误。未执行全部 DAG。 |
| 本地回归 | 95 项测试通过，包含 Superset 单元测试。标准和精简 Compose 配置均可解析。 |
| Doris 4.1.3 | 临时实例拒绝 deltalake 和 delta_lake 目录类型。HMS 目录可创建，无项目 Gold 目录可供现场比对。历史查询兼容性尚未通过。 |

以上记录不代表已迁移现有数据卷、完成跨表物理原子提交或通过连续运行压测。

### 分批验证补充

- 独立 Spark 容器中使用 Silver、Gold 两张测试表验证固定快照。源表新增一行后旧清单读取结果不变，冲突的重试被拒绝。未对全部十二张表做一次联合实跑。
- 临时 PostgreSQL 验证清单提交前不可见、回滚保留旧入口、第二次成功发布后可以指定旧版本查询。Airflow 开启物理快照时解析 24 个 DAG，Gold DAG 有 10 个任务。
- 三张信贷最新日 SQL 在临时 PostgreSQL 执行，使用合成数据及模拟用户范围。最新日逾期清零时读取新日期，排除未来数据及不可见机构，空用户名返回零行。未刷新运行中的 Superset。
- 已归档 90 个历史及可选文件，原始源码仍保留。全栈持续验收预检有 23 个服务缺失或不健康，未进入计时阶段。
