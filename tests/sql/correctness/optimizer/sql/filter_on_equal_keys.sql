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
CREATE TABLE ${case_db}.samples (x DOUBLE, z TIMESTAMP(6) WITH TIME ZONE);

-- query 2
-- @expect_update_count=3
INSERT INTO ${case_db}.samples VALUES
    (0e0, TIMESTAMP '2026-11-03 00:00:00.000000 UTC'),
    (-0e0, TIMESTAMP '2026-11-03 00:00:00.000000 UTC'),
    (1e0, TIMESTAMP '2026-11-04 00:00:00.000000 UTC');

-- query 3
-- @explain_contains=predicates: x >=
SELECT n FROM (
    SELECT x, count(*) AS n FROM ${case_db}.samples GROUP BY x
) groups_of_keys WHERE x >= 0e0 ORDER BY n;

-- query 4
-- @explain_contains=predicates: x >=
SELECT n FROM (
    SELECT x, count(*) OVER (PARTITION BY x) AS n FROM ${case_db}.samples
) w WHERE x >= 0e0 ORDER BY n;

-- query 5
-- @non_trino=Trino filters equivalent keys before grouping and counts only part of the group.
-- @explain_not_contains=predicates:
SELECT n FROM (
    SELECT x, count(*) OVER (PARTITION BY x) AS n FROM ${case_db}.samples
) w WHERE 1e0 / x > 2e0 ORDER BY n;

-- query 6
-- @explain_contains=predicates: z >=
SELECT n FROM (
    SELECT z, count(*) AS n FROM ${case_db}.samples GROUP BY z
) groups_of_keys WHERE z >= TIMESTAMP '2026-11-03 00:00:00.000000 UTC' ORDER BY n;

-- query 7
-- @explain_contains=predicates: z >=
SELECT n FROM (
    SELECT z, count(*) OVER (PARTITION BY z) AS n FROM ${case_db}.samples
) w WHERE z >= TIMESTAMP '2026-11-03 00:00:00.000000 UTC' ORDER BY n;

-- query 8
-- @explain_not_contains=predicates:
SELECT n FROM (
    SELECT z, count(*) OVER (PARTITION BY z) AS n FROM ${case_db}.samples
) w WHERE CAST(z AS DATE) = DATE '2026-11-03' ORDER BY n;

-- query 9
-- The result contains the positive zero with both signs counted.
-- @non_trino=Trino filters equivalent keys before grouping and counts only part of the group.
SELECT n FROM (
    SELECT x, count(*) OVER (PARTITION BY x) AS n FROM (VALUES 0e0, -0e0, 1e0) t(x)
) w WHERE 1e0 / x > 2e0;

-- query 10
-- Neither representative can produce a partial count.
-- @non_trino=Trino filters equivalent keys before grouping and counts only part of the group.
SELECT n FROM (
    SELECT x, count(*) AS n FROM (VALUES 0e0, -0e0, 1e0) t(x) GROUP BY x
) g WHERE 1e0 / x > 2e0 AND n <> 2;

-- query 11
-- @non_trino=Trino filters before completing the set difference and removes only one sign of zero.
SELECT x FROM (
    (VALUES 0e0) EXCEPT (VALUES -0e0)
) t(x) WHERE 1e0 / x > 0e0;

-- query 12
-- The two instants compare equal but their local dates differ.
-- @non_trino=Trino filters equivalent keys before grouping and counts only part of the group.
SELECT n FROM (
    SELECT z, count(*) OVER (PARTITION BY z) AS n
    FROM (VALUES TIMESTAMP '2026-11-03 01:00:00 UTC',
                 TIMESTAMP '2026-11-02 17:00:00 America/Los_Angeles') t(z)
) w WHERE CAST(z AS DATE) = DATE '2026-11-03';
