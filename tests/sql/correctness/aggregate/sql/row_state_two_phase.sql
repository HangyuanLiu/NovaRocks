-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- query 1
CREATE TABLE ${case_db}.row_exchange (
    part_id INTEGER, g INTEGER, id INTEGER, n INTEGER
) WITH (format_version = 3, partitioning = ARRAY['part_id']);

-- query 2
-- @expect_update_count=3072
INSERT INTO ${case_db}.row_exchange
SELECT p, i % 4, (p - 1) * 512 + i, IF(i % 5 = 0, NULL, i % 3)
FROM UNNEST(sequence(1, 6)) parts(p)
CROSS JOIN UNNEST(sequence(1, 512)) items(i);

-- query 3
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
-- @order_sensitive=true
SELECT g, min(ROW(1))[1] AS min_one, max(ROW(1))[1] AS max_one,
       min(ROW(1, id))[2] AS min_id, max(ROW(1, id))[2] AS max_id,
       min(ROW(coalesce(n, 0)))[1] AS min_n, max(ROW(coalesce(n, 0)))[1] AS max_n,
       max(IF(g <> 3, ROW(1, id)))[2] AS nullable_id
FROM ${case_db}.row_exchange GROUP BY g ORDER BY g;

-- query 4
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
-- @order_sensitive=true
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule'
SELECT g, min(ROW(1))[1] AS min_one, max(ROW(1))[1] AS max_one,
       min(ROW(1, id))[2] AS min_id, max(ROW(1, id))[2] AS max_id,
       min(ROW(coalesce(n, 0)))[1] AS min_n, max(ROW(coalesce(n, 0)))[1] AS max_n,
       max(IF(g <> 3, ROW(1, id)))[2] AS nullable_id
FROM ${case_db}.row_exchange GROUP BY g ORDER BY g;

-- query 5
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @order_sensitive=true
SELECT g, min(ARRAY[ROW(1)])[1][1] AS min_list, max(ARRAY[ROW(1)])[1][1] AS max_list,
       min(ROW(ARRAY[1]))[1][1] AS min_row, max(ROW(ARRAY[1]))[1][1] AS max_row,
       max(ROW(id))[1] AS last_id, max(ARRAY[1])[1] AS one
FROM ${case_db}.row_exchange GROUP BY g ORDER BY g;

-- query 6
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
-- @order_sensitive=true
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule'
SELECT g, min(ARRAY[ROW(1)])[1][1] AS min_list, max(ARRAY[ROW(1)])[1][1] AS max_list,
       min(ROW(ARRAY[1]))[1][1] AS min_row, max(ROW(ARRAY[1]))[1][1] AS max_row,
       max(ROW(id))[1] AS last_id, max(ARRAY[1])[1] AS one
FROM ${case_db}.row_exchange GROUP BY g ORDER BY g;

-- query 7
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @order_sensitive=true
SELECT g, cardinality(histogram(ROW(1, n))) AS bins,
       cardinality(multimap_agg(g, ROW(1, id))[g]) AS members,
       cardinality(map_union(MAP(ARRAY[id], ARRAY[ROW(1, id)]))) AS keys,
       approx_distinct(ROW(1, g)) AS approx_groups
FROM ${case_db}.row_exchange GROUP BY g ORDER BY g;

-- query 8
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
-- @order_sensitive=true
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule'
SELECT g, cardinality(histogram(ROW(1, n))) AS bins,
       cardinality(multimap_agg(g, ROW(1, id))[g]) AS members,
       cardinality(map_union(MAP(ARRAY[id], ARRAY[ROW(1, id)]))) AS keys,
       approx_distinct(ROW(1, g)) AS approx_groups
FROM ${case_db}.row_exchange GROUP BY g ORDER BY g;

-- query 9
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @order_sensitive=true
SELECT g, count(DISTINCT ROW(1, n)) AS kinds
FROM ${case_db}.row_exchange GROUP BY g ORDER BY g;

-- query 10
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
-- @order_sensitive=true
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule'
SELECT g, count(DISTINCT ROW(1, n)) AS kinds
FROM ${case_db}.row_exchange GROUP BY g ORDER BY g;

-- query 11
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
-- @order_sensitive=true
SELECT g, any_value(ROW(1, id))[1] AS one,
       cardinality(array_agg(ROW(1, id))) AS members,
       max_by(ROW(1, id), id)[2] AS last_id, cardinality(map_agg(id, ROW(1, id))) AS keys
FROM ${case_db}.row_exchange GROUP BY g ORDER BY g;

-- query 12
-- @explain_contains=HASH AGGREGATE (SINGLE)
-- @explain_contains=HASH AGGREGATE (DISTINCT_GLOBAL,
-- @explain_not_contains=HASH AGGREGATE (LOCAL
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule'
SELECT max(r)[2] AS last_id
FROM (SELECT DISTINCT ROW(1, id) AS r FROM ${case_db}.row_exchange) t;
