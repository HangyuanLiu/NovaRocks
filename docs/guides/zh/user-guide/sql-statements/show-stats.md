<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# SHOW STATS

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

查看一张表或一条查询的输出估计。SHOW STATS 读取规划所需的元数据，不执行目标查询，也不更新统计。要获得准确的行数，请执行 `COUNT(*)`。

在 Iceberg REST 表上执行 [drop_extended_stats](../connectors/iceberg/procedures.md#drop_extended_stats) 后，依赖扩展统计的去重值估计可能变为 NULL。仍可从数据文件得到行数、上下界等信息。按需重新 ANALYZE。

## 语法

```text
SHOW STATS FOR table_name
SHOW STATS FOR (query)
```

表名写法与 `SHOW STATS FOR (SELECT * FROM table_name)` 等价。两种写法都检查查询所需的权限，并应用[行过滤与列掩码](../security/access.md#行过滤与列掩码)。如果目录要求分区过滤，查询中保留的每次扫描都需要满足要求。自连接的两边分别检查。

## 如何读结果

每个输出列占一行，按查询中的位置排列。使用别名时，`column_name` 显示别名，同名列仍分开显示。末行只有 `row_count`，表示整个结果的估计行数，可以有小数。

| 列 | 含义 |
| --- | --- |
| `data_size` | 估计的内容字节数 |
| `distinct_values_count` | 估计的非空不同值数 |
| `nulls_fraction` | 空值所占比例，范围为 0 到 1 |
| `low_value`、`high_value` | 以字符串表示的估计下界和上界 |

未知项为 NULL。例如 Hive 分区键可能有已知的不同值数和上下界，而总行数未知。如果读取统计时遇到无法解释的清单，语句会返回错误。

Iceberg 的不同值数可能来自早于最近一次写入的统计。显示时会结合行数和取值范围调整。如果清单缺少空值计数，规划器可以根据行数和不同值数估算空值比例。例如，表有 5 行，新列只有 1 个不同值时，显示的 0.1 是估计值。可执行 [ANALYZE](analyze.md) 更新不同值数。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。

```sql
SHOW STATS FOR lake.demo_shop.sales;
SHOW STATS FOR (SELECT total AS amount FROM lake.demo_shop.sales WHERE id = 1);
```

第一条显示全表行数 2，total 的空值比例为 0.5，id 上下界为 1 和 2。第二条只显示 amount 和汇总行，估计对应过滤后的查询输出。

## 相关操作

[ANALYZE](analyze.md)
