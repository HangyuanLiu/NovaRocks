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

-- A published tuple must be one of the actual rows, even when either JSON
-- field can be rendered in several ways.
SELECT
    count(*) AS n,
    ((json_format(a) = '1' AND json_format(b) = '2.00')
       OR (json_format(a) = '1.00' AND json_format(b) = '2')) AS actual_row
FROM (VALUES (JSON '1', JSON '2.00'), (JSON '1.00', JSON '2')) t(a,b)
GROUP BY a,b;

-- Testing a representation-sensitive predicate after choosing a complete
-- group can yield zero or one result. An input-side filter produces n=1.
-- @non_trino=Trino replaces the compared value with an equal one that prints differently.
WITH grouped AS (
    SELECT count(*) AS n
    FROM (VALUES JSON '1', JSON '1.00') t(j)
    GROUP BY j
    HAVING json_format(j) = '1.00'
)
SELECT count(*) <= 1 AS at_most_one, coalesce(sum(n), 2) = 2 AS complete_group
FROM grouped;

SELECT count(*) AS groups, count(j) AS non_sql_null_groups
FROM (
    SELECT DISTINCT j
    FROM (VALUES JSON '1', JSON '1.00', JSON 'null', CAST(NULL AS JSON)) t(j)
) d;

SELECT count(*) AS groups, bool_and(json_format(j) IN ('1','1.00')) AS actual_value
FROM (SELECT JSON '1' AS j UNION DISTINCT SELECT JSON '1.00') d;

SELECT CAST(grouping(j) AS BIGINT) AS grouping_mask, j IS NULL AS is_sql_null, count(*) AS n
FROM (VALUES JSON '1', JSON '1.00') t(j)
GROUP BY ROLLUP(j)
ORDER BY grouping_mask;

-- Empty keyed input has the original output declaration and no representative.
SELECT j
FROM (SELECT JSON '1' AS j WHERE FALSE) t
GROUP BY j;

-- @expect_error=[sql.analyze.unsupported_query_shape]
SELECT count(*) FROM (SELECT ARRAY[JSON '1'] AS a WHERE FALSE) t GROUP BY a;

-- @expect_error=[sql.analyze.unsupported_query_shape]
SELECT DISTINCT a FROM (SELECT ARRAY[JSON '1'] AS a WHERE FALSE) t;

-- @expect_error=[sql.analyze.unsupported_query_shape]
SELECT JSON '1' AS j WHERE FALSE INTERSECT SELECT JSON '1';

-- @expect_error=[sql.analyze.unsupported_query_shape]
SELECT JSON '1' AS j WHERE FALSE EXCEPT SELECT JSON '2';

-- @expect_error=[sql.analyze.unsupported_query_shape]
SELECT row_number() OVER (PARTITION BY j) FROM (SELECT JSON '1' AS j WHERE FALSE) t;

SELECT json_format(a[1]) AS doc
FROM (SELECT ARRAY[JSON '1'] AS a UNION ALL SELECT ARRAY[JSON '2']) t
WHERE a = ARRAY[JSON '1.00']
ORDER BY doc;

-- The original global aggregate authors its empty-input result.
SELECT count(DISTINCT j) AS counted, array_agg(DISTINCT j) IS NULL AS empty_items
FROM (SELECT JSON '1' AS j WHERE FALSE) t;

-- query 14
CREATE TABLE ${case_db}.json_exchange (
    part_id INTEGER, g INTEGER, id INTEGER, n INTEGER
) WITH (format_version = 3, partitioning = ARRAY['part_id']);

-- query 15
INSERT INTO ${case_db}.json_exchange
SELECT p, i % 4, (p - 1) * 512 + i, IF(i % 5 = 0, NULL, i % 3)
FROM UNNEST(sequence(1, 6)) parts(p)
CROSS JOIN UNNEST(sequence(1, 512)) items(i);

-- query 16
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT DISTINCT JSON '1' AS j FROM ${case_db}.json_exchange;

-- query 17
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @order_sensitive=true
SELECT json_format(j) AS doc, max(id) AS last_id, count(*) AS n
FROM (SELECT CAST(coalesce(n, 0) AS json) AS j, id FROM ${case_db}.json_exchange) t
GROUP BY j ORDER BY doc;

-- query 18
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @order_sensitive=true
SELECT json_format(j) AS doc, count(*) AS n
FROM (SELECT IF(n > 1, JSON '1', JSON '2') AS j FROM ${case_db}.json_exchange) t
GROUP BY j ORDER BY doc;

-- query 19
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @order_sensitive=true
SELECT json_format(j) AS doc, k, count(*) AS n
FROM (SELECT CAST(n AS json) AS j, coalesce(g, 0) AS k FROM ${case_db}.json_exchange) t
GROUP BY j, k ORDER BY doc, k;

-- query 20
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
SELECT JSON '1' AS j FROM ${case_db}.json_exchange
UNION SELECT JSON '1' AS j FROM ${case_db}.json_exchange;

-- query 21
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
SELECT count(*) AS groups
FROM (SELECT CAST(ROW(id) AS json) AS j FROM ${case_db}.json_exchange GROUP BY 1) t;

-- query 22
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
SELECT count(*) AS n, json_format(j) IN ('1', '1.00') AS actual_value
FROM (SELECT IF(g = 1, JSON '1', JSON '1.00') AS j FROM ${case_db}.json_exchange) t
GROUP BY j;

-- query 23
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @order_sensitive=true
SELECT grouping(j, k) AS mask, json_format(j) AS doc, k, count(*) AS n
FROM (SELECT JSON '1' AS j, coalesce(g, 0) AS k FROM ${case_db}.json_exchange) t
GROUP BY GROUPING SETS ((j, k), (k)) ORDER BY mask, k;

-- query 24
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
-- @order_sensitive=true
SELECT grouping(j, k) AS mask, json_format(j) AS doc, k, count(*) AS n
FROM (SELECT JSON '1' AS j, coalesce(g, 0) AS k FROM ${case_db}.json_exchange) t
GROUP BY GROUPING SETS ((j, k), ()) ORDER BY mask, k;

-- query 25
SELECT DISTINCT JSON '1' AS j FROM ${case_db}.json_exchange WHERE FALSE;

-- query 26
-- @order_sensitive=true
SELECT json_format(j) AS doc, count(*) AS n FROM (SELECT json_parse(CAST(n AS varchar)) AS j FROM ${case_db}.json_exchange) t GROUP BY j ORDER BY doc;

-- query 27
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @order_sensitive=true
SELECT count(*) AS n FROM ${case_db}.json_exchange
GROUP BY CAST(ROW(id) AS json) ORDER BY n DESC LIMIT 1;
