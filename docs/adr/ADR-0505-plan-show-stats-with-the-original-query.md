---
id: ADR-0505
title: "Plan SHOW STATS with the original query"
domain: [sql-compiler, provider-spi, sql-language]
status: active
supersedes: []
superseded-by: null
date: 2027-01-02
provenance:
  - "discussion: 2026-12-31 Hive statistics on relations and queries"
  - "reference: Trino 484 ShowStatsRewrite, QueryExplainer, StatsNormalizer and TableScanValidator"
related: [ADR-0232, ADR-0377, ADR-0420, ADR-0425, ADR-0488]
code-anchors:
  - "novarocks/query/statements/src/sql/trino_admission.rs (ShowStats)"
  - "novarocks/query/statements/src/preparation/final_plan.rs (plan_statistics)"
  - "novarocks/query/statements/src/connector_read_facts/negotiation.rs (validate_statistics_scans)"
  - "novarocks/sql/planner/src/compiler/logical_explain/estimates.rs (SqlOutputEstimates::from_root)"
  - "novarocks/query/statements/src/service/show_stats.rs (render_local)"
---

## 问题

订单表按日期分区，目录要求指定分区条件。直接根据表定义显示统计会漏掉扫描校验，也无法回答某天订单的预计行数。自连接即使两边读同一张表，也可能只有一边指定了日期。根据表名合并两侧条件会放过另一侧的全表扫描。

## 决定

沿用 [Trino 484 的改写](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/core/trino-main/src/main/java/io/trino/sql/rewrite/ShowStatsRewrite.java#L147-L176)。表名展开为对该关系的全列查询，括号内的查询直接沿用原语法树。保留 SHOW STATS 的语句身份、会话、授权和本地结果窗口。目标转发、视图展开、列权限、行过滤和掩码沿用原查询的绑定。

显式展示产生统计需求。按绑定取得原始事实，按各次扫描的静态选择取估计。逻辑优化之后，沿普通查询的最终读协商检查每个保留的扫描。已消除的扫描无须补条件，授权仍要通过。检查通过即返回根估计，无须冻结读取、分发 Task 或写入统计。ANALYZE 继续由采集和发布服务处理。

结果按输出位置取名称，按列标识取估计。两个同名输出占两行。行数是可缺失的浮点数。即使总行数未知，分区键仍可能有已知的不同值数、空值比例和范围。单边界可以独立展示，只有成对的边界才用于区间计算。成本模型用的默认行数、最小行数和默认宽度不充当已知统计。Iceberg 仍按数据版本选择清单和已登记的列统计。实时估计为零与已证明为空的关系保留各自的列估计。

显式统计读取保留 Connector 原始错误。缺少某一项指标时仅该项未知，读取清单失败则沿规划路径返回错误。对于有行数和不同值数的 Iceberg 扫描，缺少空值计数时按 [Trino 484 的扫描规则](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/core/trino-main/src/main/java/io/trino/cost/TableScanStatsRule.java#L110-L129) 使用规划器给出的空值比例估计。只有展示扫描结果时才使用这份估计。过滤和连接推导继续区分实测的空值比例和按不同值数推算的比例。

## 取舍

普通投影仍按 ADR-0425 按需读取统计。显式展示可能需要额外的元数据访问，代价由原语句承担。为基表单独保留一个读者会重复授权、目标解析和估计归一化，且难以与过滤、投影、连接的结果一致。此处更新 ADR-0232 的统计展示部分，采集、发布和维护状态表的职责不变。
