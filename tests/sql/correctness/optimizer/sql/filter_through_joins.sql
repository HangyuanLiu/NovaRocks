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
CREATE TABLE ${case_db}.events (id INTEGER, dt VARCHAR)
WITH (partitioning = ARRAY['dt']);

-- query 2
-- @expect_update_count=4
INSERT INTO ${case_db}.events VALUES
    (1, '2026-11-02'), (2, '2026-11-03'), (3, '2026-11-03'), (4, '2026-11-04');

-- query 3
CREATE TABLE ${case_db}.dim (k INTEGER, ds VARCHAR);

-- query 4
-- @expect_update_count=3
INSERT INTO ${case_db}.dim VALUES
    (1, '2026-11-03'), (2, '2026-11-02'), (5, '2026-11-03');

-- query 5
-- The LEFT JOIN preserves events. A filter on its input can precede the match.
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e LEFT JOIN ${case_db}.dim d ON e.id = d.k
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 6
-- The nullable side receives NULL only after matching.
-- @explain_not_contains=predicates: CAST(d.ds AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e LEFT JOIN ${case_db}.dim d ON e.id = d.k
WHERE CAST(d.ds AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 7
-- @explain_contains=predicates: CAST(d.ds AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e LEFT JOIN ${case_db}.dim d ON e.id = d.k
    AND CAST(d.ds AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 8
-- An ON clause cannot remove a preserved row.
-- @explain_not_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e LEFT JOIN ${case_db}.dim d ON e.id = d.k
    AND CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 9
-- The RIGHT JOIN preserves events. A filter on its input can precede the match.
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.dim d RIGHT JOIN ${case_db}.events e ON e.id = d.k
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 10
-- The nullable side receives NULL only after matching.
-- @explain_not_contains=predicates: CAST(d.ds AS Date32)
SELECT e.id, d.k FROM ${case_db}.dim d RIGHT JOIN ${case_db}.events e ON e.id = d.k
WHERE CAST(d.ds AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 11
-- @explain_contains=predicates: CAST(d.ds AS Date32)
SELECT e.id, d.k FROM ${case_db}.dim d RIGHT JOIN ${case_db}.events e ON e.id = d.k
    AND CAST(d.ds AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 12
-- An ON clause cannot remove a preserved row.
-- @explain_not_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.dim d RIGHT JOIN ${case_db}.events e ON e.id = d.k
    AND CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 13
-- @explain_not_contains=predicates: CAST(
SELECT e.id, d.k FROM ${case_db}.events e FULL JOIN ${case_db}.dim d ON e.id = d.k
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 14
-- @explain_not_contains=predicates: CAST(
SELECT e.id, d.k FROM ${case_db}.events e FULL JOIN ${case_db}.dim d ON e.id = d.k
    AND CAST(d.ds AS DATE) = DATE '2026-11-03' ORDER BY e.id NULLS LAST, d.k;

-- query 15
-- The match can rule out rows on which the CAST would fail.
-- @explain_not_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e JOIN ${case_db}.dim d ON e.id = d.k
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 16
-- @explain_contains=predicates: e.dt = '2026-11-03'
SELECT e.id, d.k FROM ${case_db}.events e JOIN ${case_db}.dim d ON e.id = d.k
WHERE e.dt = '2026-11-03' ORDER BY e.id;

-- query 17
-- The match can rule out rows on which the CAST would fail.
-- @explain_not_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e JOIN ${case_db}.dim d ON e.id = d.k
   AND CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 18
-- @explain_contains=predicates: e.dt = '2026-11-03'
SELECT e.id, d.k FROM ${case_db}.events e JOIN ${case_db}.dim d ON e.id = d.k
   AND e.dt = '2026-11-03' ORDER BY e.id;

-- query 19
-- A WHERE equality supplies the join condition even for a written CROSS JOIN.
-- @explain_not_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e CROSS JOIN ${case_db}.dim d
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' AND e.id = d.k ORDER BY e.id;

-- query 20
-- @explain_not_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e JOIN ${case_db}.dim d ON e.id < d.k
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id, d.k;

-- query 21
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e CROSS JOIN ${case_db}.dim d
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03'
ORDER BY e.id, d.k;

-- query 22
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e JOIN ${case_db}.dim d ON true
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03'
ORDER BY e.id, d.k;

-- query 23
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e JOIN ${case_db}.dim d ON CAST(e.dt AS DATE) = DATE '2026-11-03'
ORDER BY e.id, d.k;

-- query 24
-- The nullable input consumes the complete condition.
-- @explain_contains=predicates: CAST(d.ds AS Date32)
SELECT e.id, d.k FROM ${case_db}.events e LEFT JOIN ${case_db}.dim d
    ON CAST(d.ds AS DATE) = DATE '2026-11-03' ORDER BY e.id, d.k;

-- query 25
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id FROM ${case_db}.events e
WHERE e.id IN (SELECT d.k FROM ${case_db}.dim d)
  AND CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 26
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id FROM ${case_db}.events e
WHERE e.id NOT IN (SELECT d.k FROM ${case_db}.dim d)
  AND CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 27
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id FROM ${case_db}.events e
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.dim d WHERE d.k = e.id)
  AND CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 28
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id FROM ${case_db}.events e
WHERE (e.id IN (SELECT d.k FROM ${case_db}.dim d) OR e.id = 3)
  AND CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 29
-- @explain_not_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id FROM ${case_db}.events e
WHERE EXISTS (SELECT 1 FROM ${case_db}.dim d WHERE d.k = e.id)
  AND CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 30
-- Iceberg enforces this partition constraint exactly below the semi join.
-- @explain_contains=connector-filter scan=cr0 disposition=exact
-- @explain_contains=column=dt ordinal=1 values=["2026-11-03","2026-11-03"] null_allowed=false exact_eligible=true sql_guarantee=exact extraction_exact=true
-- @explain_not_contains=predicates: e.dt = '2026-11-03'
SELECT e.id FROM ${case_db}.events e
WHERE EXISTS (SELECT 1 FROM ${case_db}.dim d WHERE d.k = e.id)
  AND e.dt = '2026-11-03' ORDER BY e.id;

-- query 31
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, (SELECT max(k) FROM ${case_db}.dim) AS greatest_key
FROM ${case_db}.events e WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 32
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, (SELECT d.ds FROM ${case_db}.dim d WHERE d.k = e.id) AS matching_day
FROM ${case_db}.events e WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 33
-- @explain_contains=predicates: CAST(e.dt AS Date32)
SELECT e.id, counts.n FROM ${case_db}.events e
CROSS JOIN LATERAL (SELECT count(*) AS n FROM ${case_db}.dim d WHERE d.k = e.id) counts
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' ORDER BY e.id;

-- query 34
-- @explain_contains=predicates: CAST(
-- @explain_contains=partition_limit=1 topn_type=ROW_NUMBER
SELECT id, k FROM (
    SELECT e.id, e.dt, d.k, row_number() OVER (PARTITION BY e.dt ORDER BY e.id) AS rn
    FROM ${case_db}.events e LEFT JOIN ${case_db}.dim d ON e.id = d.k
) ranked WHERE rn = 1 AND CAST(dt AS DATE) = DATE '2026-11-03';
