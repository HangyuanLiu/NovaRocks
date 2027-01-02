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
CREATE TABLE ${case_db}.events (id INTEGER, dt VARCHAR, items ARRAY(INTEGER), s VARCHAR);

-- query 2
-- @expect_update_count=2
INSERT INTO ${case_db}.events VALUES
    (1, 'bad', ARRAY[], 'bad'), (3, '2026-11-03', ARRAY[7], '42');

-- query 3
CREATE TABLE ${case_db}.dim (k INTEGER);

-- query 4
-- @expect_update_count=1
INSERT INTO ${case_db}.dim VALUES (3);

-- query 5
-- Prevent a runtime join filter from hiding an invalid input before the scan evaluates it.
SET SESSION enable_dynamic_filtering = false;

-- query 6
-- The empty array would have removed the invalid row.
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT e.id, x FROM ${case_db}.events e CROSS JOIN UNNEST(e.items) u(x)
WHERE x > 0 AND CAST(e.dt AS DATE) = DATE '2026-11-03';

-- query 7
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT e.id, x FROM ${case_db}.events e CROSS JOIN UNNEST(e.items) u(x)
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' AND x > 0;

-- query 8
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT id FROM (
    SELECT id, dt, row_number() OVER (PARTITION BY dt ORDER BY id) AS rn FROM ${case_db}.events e
) e
WHERE rn = 2 AND CAST(e.dt AS DATE) = DATE '2026-11-03';

-- query 9
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT id FROM (
    SELECT id, dt, row_number() OVER (PARTITION BY dt ORDER BY id) AS rn FROM ${case_db}.events e
) e
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' AND rn = 2;

-- query 10
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT dt FROM (
    SELECT dt, count(*) AS n FROM ${case_db}.events e GROUP BY dt
) e
WHERE n > 100 AND CAST(e.dt AS DATE) = DATE '2026-11-03';

-- query 11
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT dt FROM (
    SELECT dt, count(*) AS n FROM ${case_db}.events e GROUP BY dt
) e
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' AND n > 100;

-- query 12
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT e.id FROM ${case_db}.events e
WHERE e.id IN (SELECT d.k FROM ${case_db}.dim d) AND CAST(e.dt AS DATE) = DATE '2026-11-03';

-- query 13
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT e.id FROM ${case_db}.events e
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' AND e.id IN (SELECT d.k FROM ${case_db}.dim d);

-- query 14
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT e.id FROM ${case_db}.events e
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.dim d WHERE d.k - 2 = e.id) AND CAST(e.dt AS DATE) = DATE '2026-11-03';

-- query 15
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT e.id FROM ${case_db}.events e
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' AND NOT EXISTS (SELECT 1 FROM ${case_db}.dim d WHERE d.k - 2 = e.id);

-- query 16
-- The match must exclude the invalid row before the CAST.
SELECT e.id FROM ${case_db}.events e
WHERE EXISTS (SELECT 1 FROM ${case_db}.dim d WHERE d.k = e.id) AND CAST(e.dt AS DATE) = DATE '2026-11-03';

-- query 17
SELECT e.id FROM ${case_db}.events e
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' AND EXISTS (SELECT 1 FROM ${case_db}.dim d WHERE d.k = e.id);

-- query 18
SELECT e.id FROM ${case_db}.events e JOIN ${case_db}.dim d ON e.id = d.k
WHERE d.k > 0 AND CAST(e.dt AS DATE) = DATE '2026-11-03';

-- query 19
SELECT e.id FROM ${case_db}.events e JOIN ${case_db}.dim d ON e.id = d.k
WHERE CAST(e.dt AS DATE) = DATE '2026-11-03' AND d.k > 0;

-- query 20
SELECT e.id, x FROM ${case_db}.events e CROSS JOIN UNNEST(e.items) u(x)
WHERE x > 0 AND TRY_CAST(e.dt AS DATE) = DATE '2026-11-03';

-- query 21
SELECT e.id, x FROM ${case_db}.events e CROSS JOIN UNNEST(e.items) u(x)
WHERE TRY_CAST(e.dt AS DATE) = DATE '2026-11-03' AND x > 0;

-- query 22
-- Restrict the input before evaluating the UNNEST argument.
SELECT e.id, x FROM ${case_db}.events e CROSS JOIN UNNEST(ARRAY[CAST(e.s AS BIGINT)]) u(x)
WHERE x > 0 AND e.id = 3;

-- query 23
SELECT e.id, x FROM ${case_db}.events e CROSS JOIN UNNEST(ARRAY[CAST(e.s AS BIGINT)]) u(x)
WHERE e.id = 3 AND x > 0;

-- query 24
SET SESSION enable_dynamic_filtering = true;
