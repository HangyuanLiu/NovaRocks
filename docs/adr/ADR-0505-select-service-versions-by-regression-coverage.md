---
id: ADR-0505
title: "Select service versions by regression coverage"
domain: [test-fixtures]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0453
    link: "ADR-0453-compose-relations-inside-sql-connectors.md"
    scope: "Run the driver probe against the declared MySQL regression version."
  - id: ADR-0481
    link: "ADR-0481-bind-read-only-hive-metastore-calls-to-the-selected-catalog.md"
    scope: "Compare the declared HMS releases when changing the wire protocol."
date: 2027-01-02
provenance:
  - "discussion: 2027-01-02 Hive Metastore and MySQL regression coverage"
code-anchors:
  - "docker/fixture-inputs/versions.json (images, derived_images)"
  - "docker/iceberg-hive/protocol.py (VERSIONS)"
  - "tests/system-test-runner/src/scenarios/hive_hms.rs (bind_matrix)"
  - "tests/cluster-harness/src/reference_inputs.rs (mysql_image)"
  - "tests/sql/runner/library/src/run_variant.rs (FixtureVariant::bind)"
---

## 问题

哪些服务版本需要进入常规回归，哪些结论必须通过单独的版本对照取得？

## 背景与执行事实

连接器可以接受的服务版本、生成协议绑定使用的定义、测试实际连接的版本各有来源。
例如 MySQL 的连接逻辑接受 8 和 9。即便两者使用同一套预期，一台服务器的结果也只能证明该服务器的行为。
Hive 的第 3 代和第 4 代客户端分别处理统计信息，协议对照还要区分服务端的目录和分区行为。

| 使用方 | 需要的事实 |
|---|---|
| SQL 运行器 | 按用例选择服务。纯 MySQL 用例使用一个私有实例，跨目录用例还要连接 Iceberg REST。实际版本从服务读取 |
| MySQL System 与独立驱动 | 同一服务版本上分别验证元数据、读取、两种 GTID 模式下的写入和登录，以及 TLS、断流和会话结束 |
| HMS 准备者和 System | 服务逐版启动，使用独立的 Derby 库与端口。准备者记录服务自报版本，读者核对矩阵后执行协议、目录发现和故障转移对照 |

## 考虑过的选项

- **每种可连接版本都跑全套（成本否决）。** 能发现发行版独有的变化。当前 MySQL 用例没有按主版本区分预期，重复启动两套服务会增加镜像和运行成本。Trino 484 的常用 MySQL 测试与最新版类型映射测试也分别选择版本。
- **每个产品只测一个版本（设计否决）。** 这样最省资源，但无法验证两个 HMS 代际的协议和统计接口。
- **按要保护的行为选代表版本（采用）。** 保留两个 HMS 代际，MySQL 选 8.4，沿用同版本内的差异测试。每次增减版本都明确获得或失去的证据。

## 裁决

1. **版本选择。** 共享 HMS 使用 3.1.3，协议矩阵使用 3.1.3 和 4.0.1。MySQL SQL、System 和独立驱动共用 8.4 系列。镜像标签由版本清单声明。准备者与读者使用相同的发行版集合。
2. **复验范围。** 修改 MySQL 驱动后，在声明版本上复验 [ADR-0453 的连接与断流行为](ADR-0453-compose-relations-inside-sql-connectors.md)。改变 HMS 线协议或新增发行版时，重新生成绑定并对当前矩阵执行 [ADR-0481 的目录与调用检查](ADR-0481-bind-read-only-hive-metastore-calls-to-the-selected-catalog.md)。这两项仅替代原来的版本数量要求。
3. **运行和报告。** 按所需服务分批，保留实际镜像、服务自报版本和 GTID 模式。共享网络上的并行 HMS 项目分别使用自己的服务名、主机端口和 Derby 卷。只将实际完成的版本计入验证结论。

## 接受的妥协（诚实记录）

日常回归无法发现 MySQL 9 独有的类型、认证和驱动差异，也不能证明 HMS 4.0.0 与 4.0.1 对同一个请求的处理相同。
更换共享 HMS 时需协调旧卷的使用者。保留旧环境的团队需先用独立项目启动新版本。

## 何时重新评估

出现特定版本的用户问题、产品要承诺某一版本已经过验证、驱动或协议定义升级触及该版本的差异，或镜像与运行成本下降到可以承担额外对照时，先列明要区分的行为，再选择补充专项或扩大常规矩阵。
