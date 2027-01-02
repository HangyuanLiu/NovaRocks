---
id: ADR-0505
title: "Move filters by input and determinism"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0327
    scope: "Decision 3, R3, for moving ordinary filter terms. Keep the restrictions on crossing matching conditions, partition limits and deriving new predicates."
    link: "ADR-0327-separate-predicate-movement-from-scan-constraints.md"
date: 2027-01-02
provenance:
  - "discussion: 2027-01-02 predicate pushdown and row errors, aligned with Trino 484"
related: [ADR-0327, ADR-0406, ADR-0420, ADR-0473, ADR-0478]
code-anchors:
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/predicate_pushdown/mod.rs (can_pass)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/predicate_pushdown/key.rs (key_allows)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/predicate_pushdown/row_guarantee.rs (subtree_guarantees_predicate)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/subquery/consumers.rs (consume)"
---

## 问题

外层按日期筛选，内层按日期分区计算排名。能否只读所选日期？如果另一日期的字符串转不成日期，查询是否可能报错？

## 背景与执行事实

扫描只能利用传到本次读取的条件。排名条件必须等窗口算完，分区条件可以提前排除整个分区。若要求它前面的条件也能移动，交换两个条件的书写顺序就能改变读取范围。Trino 484 的 [PredicatePushDown](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/core/trino-main/src/main/java/io/trino/sql/planner/optimizations/PredicatePushDown.java) 对普通过滤逐项判断，内连接还检查剩余匹配条件。

## 考虑过的选项

- 等所有前置条件都移动后再移动可能报错的条件。这样能避免部分新增错误，但视图外的分区条件容易被排名条件挡住。
- 逐项移动确定的条件，另外检查匹配关系和分组等价性。可以保留更多分区裁剪机会，调用者需要明确指定转换失败时的行为。采用此方案。

## 裁决

1. 每个合取项按引用列和确定性独立移动。内部断言和依赖它的值保持原有检查顺序。相邻过滤合并时内层在前，只合并可共享的重复项。投影代入不重复计算同一项里的复杂表达式，范围比较共用一次探测值。UNION ALL 的每行只来自一个分支，允许把易变条件分发给各分支。
2. 窗口只提前排除完整分区，聚合只按所有分组集共有的键排除整组。全局聚合或空分组集仍须对空输入产生结果。集合运算按分支位置和目标类型代入。键含 JSON 时保留原检查。浮点数及带时区的键只允许直接比较、成员检查、空值判断及其布尔组合。正负零属于同组，但取倒数可能得到不同符号，不能据此删掉组内部分行。
3. 外连接上方可筛保留侧，匹配条件可筛补空侧。内连接先放置不会报错的项，重排后没有其他匹配条件才移动可能报错的单侧项。筛选用的 EXISTS 保留匹配保护，IN 在消费标记时区分。保留 LIMIT 和 TopN 的边界。分区排名只用安全的排名上界设置上限，其余条件保留在应求值的位置。
4. 查询输入已经保证的条件时，沿相同的列映射查找。向其他输入推导条件仍要求可共享且在等价值上成立。扫描约束、消除原检查和运行时过滤各自沿用原准入规则。

## 接受的妥协（诚实记录）

条件提前后，原本会被过滤掉的行也可能触发转换错误。行级策略和用户条件分别判断。若策略留在上方，先执行的用户表达式可能在错误文字中暴露被隐藏的值。策略仍决定哪些行可以返回。为避免错误的分组计数，部分代表值相关的表达式比 Trino 484 更晚执行。

## 何时重新评估

若要求策略在任何用户表达式之前执行，或引入可以在组内区分不同表示的新类型、比较或集合操作，重新检查求值顺序和键的等价性。
