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
-- Each input has three rows in the requested partition and two outside it.
CREATE TABLE ${case_db}.events (id INTEGER, dt VARCHAR, items ARRAY(INTEGER))
WITH (partitioning = ARRAY['dt']);

-- query 2
-- @expect_update_count=5
INSERT INTO ${case_db}.events VALUES
    (1, '2026-11-02', ARRAY[99]),
    (2, '2026-11-03', ARRAY[4, 5]),
    (3, '2026-11-03', ARRAY[]),
    (4, '2026-11-03', ARRAY[6]),
    (5, '2026-11-04', ARRAY[98, 97]);

-- query 3
CREATE TABLE ${case_db}.other_events (day_text VARCHAR, item_id BIGINT)
WITH (partitioning = ARRAY['day_text']);

-- query 4
-- @expect_update_count=5
INSERT INTO ${case_db}.other_events VALUES
    ('2026-11-02', 1), ('2026-11-03', 2), ('2026-11-03', 2),
    ('2026-11-03', 3000000000), ('2026-11-04', 6);

-- query 5
-- Filtering an input must not change the elements or their positions.
-- @explain_contains=predicates: CAST(
SELECT id, x FROM ${case_db}.events CROSS JOIN UNNEST(items) u(x)
WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id, x;

-- query 6
-- @statement_stats=processedRows=3
SELECT id, x FROM ${case_db}.events CROSS JOIN UNNEST(items) u(x)
WHERE dt = '2026-11-03' ORDER BY id, x;

-- query 7
-- @explain_contains=predicates: CAST(
SELECT id, x FROM ${case_db}.events LEFT JOIN UNNEST(items) u(x) ON TRUE
WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id, x;

-- query 8
-- @statement_stats=processedRows=3
SELECT id, x FROM ${case_db}.events LEFT JOIN UNNEST(items) u(x) ON TRUE
WHERE dt = '2026-11-03' ORDER BY id, x;

-- query 9
-- @explain_contains=predicates: CAST(
SELECT id, x, pos FROM ${case_db}.events CROSS JOIN UNNEST(items) WITH ORDINALITY u(x, pos)
WHERE pos = 2 AND CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id;

-- query 10
-- @statement_stats=processedRows=3
SELECT id, x, pos FROM ${case_db}.events CROSS JOIN UNNEST(items) WITH ORDINALITY u(x, pos)
WHERE pos = 2 AND dt = '2026-11-03' ORDER BY id;

-- query 11
-- The second input stores the columns in the opposite order and uses BIGINT.
-- @explain_contains=predicates: CAST(dt AS Date32)
-- @explain_contains=predicates: CAST(day_text AS Date32)
SELECT id FROM (
    SELECT id, dt FROM ${case_db}.events
    UNION ALL
    SELECT item_id, day_text FROM ${case_db}.other_events
) merged WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id;

-- query 12
-- @statement_stats=processedRows=6
SELECT id FROM (
    SELECT id, dt FROM ${case_db}.events
    UNION ALL
    SELECT item_id, day_text FROM ${case_db}.other_events
) merged WHERE dt = '2026-11-03' ORDER BY id;

-- query 13
-- @explain_contains=predicates: CAST(dt AS Date32)
-- @explain_contains=predicates: CAST(day_text AS Date32)
SELECT id FROM (
    SELECT id, dt FROM ${case_db}.events
    UNION
    SELECT item_id, day_text FROM ${case_db}.other_events
) merged WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id;

-- query 14
-- @statement_stats=processedRows=6
SELECT id FROM (
    SELECT id, dt FROM ${case_db}.events
    UNION
    SELECT item_id, day_text FROM ${case_db}.other_events
) merged WHERE dt = '2026-11-03' ORDER BY id;

-- query 15
-- @explain_contains=predicates: CAST(dt AS Date32)
-- @explain_contains=predicates: CAST(day_text AS Date32)
SELECT id FROM (
    SELECT id, dt FROM ${case_db}.events
    INTERSECT
    SELECT item_id, day_text FROM ${case_db}.other_events
) merged WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id;

-- query 16
-- @statement_stats=processedRows=6
SELECT id FROM (
    SELECT id, dt FROM ${case_db}.events
    INTERSECT
    SELECT item_id, day_text FROM ${case_db}.other_events
) merged WHERE dt = '2026-11-03' ORDER BY id;

-- query 17
-- @explain_contains=predicates: CAST(dt AS Date32)
-- @explain_contains=predicates: CAST(day_text AS Date32)
SELECT id FROM (
    SELECT id - id % 2 AS id, dt FROM ${case_db}.events
    INTERSECT ALL
    SELECT item_id, day_text FROM ${case_db}.other_events
) merged WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id;

-- query 18
-- @statement_stats=processedRows=6
SELECT id FROM (
    SELECT id - id % 2 AS id, dt FROM ${case_db}.events
    INTERSECT ALL
    SELECT item_id, day_text FROM ${case_db}.other_events
) merged WHERE dt = '2026-11-03' ORDER BY id;

-- query 19
-- @explain_contains=predicates: CAST(dt AS Date32)
-- @explain_contains=predicates: CAST(day_text AS Date32)
SELECT id FROM (
    SELECT id, dt FROM ${case_db}.events
    EXCEPT
    SELECT item_id, day_text FROM ${case_db}.other_events
) merged WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id;

-- query 20
-- @statement_stats=processedRows=6
SELECT id FROM (
    SELECT id, dt FROM ${case_db}.events
    EXCEPT
    SELECT item_id, day_text FROM ${case_db}.other_events
) merged WHERE dt = '2026-11-03' ORDER BY id;

-- query 21
-- @explain_contains=predicates: CAST(dt AS Date32)
-- @explain_contains=predicates: CAST(day_text AS Date32)
SELECT id FROM (
    SELECT item_id AS id, day_text AS dt FROM ${case_db}.other_events
    EXCEPT ALL
    SELECT id, dt FROM ${case_db}.events
) merged WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id;

-- query 22
-- @statement_stats=processedRows=6
SELECT id FROM (
    SELECT item_id AS id, day_text AS dt FROM ${case_db}.other_events
    EXCEPT ALL
    SELECT id, dt FROM ${case_db}.events
) merged WHERE dt = '2026-11-03' ORDER BY id;

-- query 23
-- A BIGINT bound must not narrow to the INTEGER input, and NULL survives.
SELECT id, dt FROM (
    SELECT id, dt FROM ${case_db}.events
    UNION ALL
    SELECT item_id, day_text FROM ${case_db}.other_events
    UNION ALL
    SELECT BIGINT '3000000001', 'constant'
    UNION ALL
    SELECT NULL, 'missing'
) merged WHERE id >= 3000000000 OR id IS NULL ORDER BY id NULLS LAST;

-- query 24
-- @explain_contains=predicates: CAST(
SELECT id, s FROM (
    SELECT id, dt, sum(id) OVER (PARTITION BY dt) AS s FROM ${case_db}.events
) w WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id;

-- query 25
-- @statement_stats=processedRows=3
SELECT id, s FROM (
    SELECT id, dt, sum(id) OVER (PARTITION BY dt) AS s FROM ${case_db}.events
) w WHERE dt = '2026-11-03' ORDER BY id;

-- query 26
-- @explain_contains=predicates: CAST(
-- @explain_contains=partition_limit=1 topn_type=ROW_NUMBER
SELECT id FROM (
    SELECT id, dt, row_number() OVER (PARTITION BY dt ORDER BY id) AS rn
    FROM ${case_db}.events
) w WHERE rn = 1 AND CAST(dt AS DATE) = DATE '2026-11-03';

-- query 27
-- @statement_stats=processedRows=3
SELECT id FROM (
    SELECT id, dt, row_number() OVER (PARTITION BY dt ORDER BY id) AS rn
    FROM ${case_db}.events
) w WHERE rn = 1 AND dt = '2026-11-03';

-- query 28
-- @explain_contains=predicates: CAST(
-- @explain_contains=partition_limit=1 topn_type=ROW_NUMBER
SELECT id FROM (
    SELECT id, dt, row_number() OVER (PARTITION BY dt ORDER BY id) AS rn
    FROM ${case_db}.events
) w WHERE CAST(dt AS DATE) = DATE '2026-11-03' AND rn = 1;

-- query 29
-- @statement_stats=processedRows=3
SELECT id FROM (
    SELECT id, dt, row_number() OVER (PARTITION BY dt ORDER BY id) AS rn
    FROM ${case_db}.events
) w WHERE dt = '2026-11-03' AND rn = 1;

-- query 30
-- @explain_contains=predicates: CAST(
SELECT id, n FROM (
    SELECT dt, id, count(*) AS n FROM ${case_db}.events
    GROUP BY GROUPING SETS ((dt, id), (dt))
) g WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id NULLS LAST;

-- query 31
-- @statement_stats=processedRows=3
SELECT id, n FROM (
    SELECT dt, id, count(*) AS n FROM ${case_db}.events
    GROUP BY GROUPING SETS ((dt, id), (dt))
) g WHERE dt = '2026-11-03' ORDER BY id NULLS LAST;

-- query 32
-- @explain_contains=predicates: CAST(
SELECT dt, n FROM (
    SELECT dt, count(*) AS n FROM ${case_db}.events GROUP BY dt
) g WHERE n > 1 AND CAST(dt AS DATE) = DATE '2026-11-03';

-- query 33
-- @statement_stats=processedRows=3
SELECT dt, n FROM (
    SELECT dt, count(*) AS n FROM ${case_db}.events GROUP BY dt
) g WHERE n > 1 AND dt = '2026-11-03';

-- query 34
-- @explain_contains=predicates: CAST(
SELECT dt, n FROM (
    SELECT dt, count(*) AS n FROM ${case_db}.events GROUP BY dt
) g WHERE CAST(dt AS DATE) = DATE '2026-11-03' AND n > 1;

-- query 35
-- @statement_stats=processedRows=3
SELECT dt, n FROM (
    SELECT dt, count(*) AS n FROM ${case_db}.events GROUP BY dt
) g WHERE dt = '2026-11-03' AND n > 1;

-- query 36
-- @explain_contains=predicates: CAST(
SELECT n FROM (
    SELECT CAST(dt AS DATE) AS d, count(*) AS n FROM ${case_db}.events GROUP BY CAST(dt AS DATE)
) t WHERE d = DATE '2026-11-03' ORDER BY n;

-- query 37
-- @statement_stats=processedRows=3
SELECT n FROM (
    SELECT dt AS d, count(*) AS n FROM ${case_db}.events GROUP BY dt
) t WHERE d = '2026-11-03' ORDER BY n;

-- query 38
-- @explain_contains=predicates: CAST(
SELECT n FROM (
    SELECT CAST(dt AS DATE) AS d, sum(id) OVER (PARTITION BY CAST(dt AS DATE)) AS n FROM ${case_db}.events
) t WHERE d = DATE '2026-11-03' ORDER BY n;

-- query 39
-- @statement_stats=processedRows=3
SELECT n FROM (
    SELECT dt AS d, sum(id) OVER (PARTITION BY dt) AS n FROM ${case_db}.events
) t WHERE d = '2026-11-03' ORDER BY n;

-- query 40
-- @explain_contains=predicates: CAST(
SELECT n FROM (
    SELECT CAST(dt AS DATE) AS d, id AS n FROM ${case_db}.events
) t WHERE d = DATE '2026-11-03' ORDER BY n;

-- query 41
-- @statement_stats=processedRows=3
SELECT n FROM (
    SELECT dt AS d, id AS n FROM ${case_db}.events
) t WHERE d = '2026-11-03' ORDER BY n;

-- query 42
-- @explain_contains=predicates:
-- @explain_contains=CAST(dt AS Date32)
SELECT n FROM (
    SELECT CAST(dt AS DATE) AS d, id AS n FROM ${case_db}.events
) t WHERE d BETWEEN DATE '2026-11-03' AND DATE '2026-11-03' ORDER BY n;

-- query 43
-- @statement_stats=processedRows=3
SELECT n FROM (
    SELECT dt AS d, id AS n FROM ${case_db}.events
) t WHERE d BETWEEN '2026-11-03' AND '2026-11-03' ORDER BY n;

-- query 44
CREATE VIEW ${case_db}.ranked AS
SELECT dt, id, row_number() OVER (PARTITION BY dt ORDER BY id DESC) AS rn
FROM ${case_db}.events;

-- query 45
-- @explain_contains=predicates: CAST(
-- @explain_contains=partition_limit=1 topn_type=ROW_NUMBER
SELECT id FROM ${case_db}.ranked WHERE rn = 1 AND CAST(dt AS DATE) = DATE '2026-11-03';

-- query 46
-- @statement_stats=processedRows=3
SELECT id FROM ${case_db}.ranked WHERE rn = 1 AND dt = '2026-11-03';

-- query 47
DROP VIEW ${case_db}.ranked;

-- query 48
-- @explain_contains=predicates: CAST(
SELECT id, running_total FROM (
    SELECT id, dt, sum(n) OVER (PARTITION BY dt ORDER BY id) AS running_total FROM (
        SELECT id, dt, count(*) OVER (PARTITION BY dt) AS n FROM ${case_db}.events
    ) inner_window
) outer_window WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id;

-- query 49
-- @statement_stats=processedRows=3
SELECT id, running_total FROM (
    SELECT id, dt, sum(n) OVER (PARTITION BY dt ORDER BY id) AS running_total FROM (
        SELECT id, dt, count(*) OVER (PARTITION BY dt) AS n FROM ${case_db}.events
    ) inner_window
) outer_window WHERE dt = '2026-11-03' ORDER BY id;

-- query 50
-- The unused partition by id must not block the filter on dt.
-- @explain_contains=predicates: CAST(
SELECT id, n FROM (
    SELECT id, dt, count(*) OVER (PARTITION BY dt) AS n,
           row_number() OVER (PARTITION BY id ORDER BY dt) AS unused_rank
    FROM ${case_db}.events
) w WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY id;

-- query 51
-- @statement_stats=processedRows=3
SELECT id, n FROM (
    SELECT id, dt, count(*) OVER (PARTITION BY dt) AS n,
           row_number() OVER (PARTITION BY id ORDER BY dt) AS unused_rank
    FROM ${case_db}.events
) w WHERE dt = '2026-11-03' ORDER BY id;

-- query 52
-- @explain_contains=predicates: CAST(
SELECT x FROM (
    SELECT dt, x FROM ${case_db}.events CROSS JOIN UNNEST(items) u(x)
    UNION ALL
    SELECT day_text, item_id FROM ${case_db}.other_events
) merged WHERE CAST(dt AS DATE) = DATE '2026-11-03' ORDER BY x;

-- query 53
-- @statement_stats=processedRows=6
SELECT x FROM (
    SELECT dt, x FROM ${case_db}.events CROSS JOIN UNNEST(items) u(x)
    UNION ALL
    SELECT day_text, item_id FROM ${case_db}.other_events
) merged WHERE dt = '2026-11-03' ORDER BY x;

-- query 54
-- The volatile term does not prevent partition pruning.
-- @statement_stats=processedRows=3
SELECT id FROM (
    SELECT dt, id, row_number() OVER (PARTITION BY dt ORDER BY id) AS rn
    FROM ${case_db}.events
) w WHERE random() < 2 AND dt = '2026-11-03' AND rn = 1;

-- query 55
-- Rollup introduces NULL after the scan. The subtotal rows must survive.
-- @explain_not_contains=predicates: id IS NULL
SELECT dt, count(*) AS n FROM ${case_db}.events
GROUP BY GROUPING SETS ((dt, id), (dt)) HAVING id IS NULL ORDER BY dt;

-- query 56
-- @explain_not_contains=predicates:
SELECT dt, count(*) AS n FROM ${case_db}.events
GROUP BY GROUPING SETS ((dt, id), (dt)) HAVING grouping(id) = 1 ORDER BY dt;

-- query 57
-- @explain_not_contains=predicates:
SELECT dt, count(*) AS n FROM ${case_db}.events
GROUP BY GROUPING SETS ((dt), ()) HAVING dt IS NULL;

-- query 58
SELECT count(*) AS n FROM ${case_db}.events HAVING false;
