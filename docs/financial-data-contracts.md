# 数据字典与指标口径

卡域使用原生成器的演示时钟。同一个无时区授权时间在 Kafka 和归一化作业中按上游约定解释，业务日采用源日历中的日期。元数据中的 `ingest_ts` 是实际 UTC 记录时间。结算和授权金额为整数 VND，贷款按原币种统计。

| 数据集 | 粒度 | 关键业务口径 |
|---|---|---|
| `silver.stg_authorizations`、`gold.fact_authorization` | 一次请求，`auth_id` | 首次接收的业务值，保留第一次和最后一次接收时间 |
| `silver.stg_app_events` | 一次 APP 事件，`event_id` | 先保留 Kafka 坐标，再按事件 ID 合并 |
| `gold.fact_transaction` | 一笔结算，`transaction_id` | 原模型过滤冲正，以交易发生时间关联 SCD2 客户版本 |
| `gold.dim_account` | 一个账户当前快照，`account_id` | 账户额度，连接卡和客户 |
| `gold.fact_dispute` | 一次争议，`dispute_id` | 保留报告时间和确认结果，一笔结算可有多条争议 |
| `gold.fact_risk_decision` | 一次评分尝试，`decision_id` | 记录策略建议、模型版本、策略版本、降级状态 |
| `gold.fact_fraud_alert` | 一次规则或 CEP 命中，`alert_id` | 规则版本和授权 ID 维持可追溯，APP CEP 采用 session ID |
| `financial_rt.dim_card_current`、`financial_rt.dim_merchant_current` | 每卡或每商户一行 | 逐行核验的 Delta 维表快照，`source_version` 记录读到的提交版本 |
| `financial_rt.dws_card_risk_5min_stream` | 一张卡的一个五分钟窗 | 使用授权去重状态和事件时间，累计结果按递增序列覆盖 |
| `gold.fact_case_feedback_event` | 一次案件状态变更，`event_id` | 保留告警、案件、修订号、判定原因和合成复核来源，不进入成熟争议标签 |
| `silver.*_cdc_state` | 一个源主键当前状态 | 保留捕获顺序和删除标记，当前查询通过过滤后的视图 |
| `bronze.card_cdc_quarantine` | 一个拒收 CDC 坐标 | 结构校验失败保留来源坐标、错误码和分类，原始消息仍在 CDC 历史表 |
| `analytics.mart_portfolio_health` 等 | 原信贷 mart 粒度 | `source_id`、`tenant_id`、币种和日期共同约束口径 |

授权与结算有不同的业务含义。外部接口接入真实数据时，需要权威关联键。风控指标按选定的最终策略尝试计数，时间和 `decision_id` 确定排序。同一个授权的其余评分尝试保留在事实表，便于审计。

`gold.bridge_authorization_transaction` 隔离合成源关联规则，以卡、商户、金额和时间复核生成器的共同计数器。没有配对的请求继续留在授权事实表。

指标 API 注册的查询口径见 `services/metric_api/catalog.py`。金额与笔数从同一粒度事实读取，成熟欺诈统计要求完整区间早于 `as_of` 至少 60 天，并按报告时间截断。PAR30、NPA 和回收率对原 Fineract mart 的分子、分母分别求和后相除。快照比率一次查询一天。零分母返回空，跨币种查询需要逐币种执行。

PostgreSQL 指标目录保留每个定义版本及其哈希。Delta 指标查询固定实际读取的源表版本，匹配已通过门禁的发布记录时标注发布时间。滚动更新的 Doris 明细指标标记为暂定。信贷指标返回查询所覆盖行的最近加载时间。

标准化消息保留 `schema_version`、`source_system`、`event_id`、`event_type`、`event_ts`、`ingest_ts`、`trace_id` 和 `payload`。对 Doris 展开必要字段，保留可追踪的 Kafka partition/offset。坏消息主题保存坐标和错误码。
