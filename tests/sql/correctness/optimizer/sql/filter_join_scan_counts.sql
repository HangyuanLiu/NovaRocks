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

-- Capture input counts for two runtime filters and an inferred partition predicate.
-- query 1
CREATE TABLE ${case_db}.events (dt VARCHAR, id INTEGER)
WITH (partitioning = ARRAY['dt']);

-- query 2
-- @expect_update_count=2000
INSERT INTO ${case_db}.events
SELECT '2026-11-' || lpad(CAST(d AS VARCHAR), 2, '0'), (d - 1) * 100 + i
FROM UNNEST(sequence(1, 20)) days(d)
CROSS JOIN UNNEST(sequence(1, 100)) items(i);

-- query 3
CREATE TABLE ${case_db}.keys_to_read (id INTEGER);

-- query 4
-- @expect_update_count=4
INSERT INTO ${case_db}.keys_to_read VALUES (201), (203), (209), (211);

-- query 5
-- @statement_stats=processedRows>0
SELECT count(*) AS matches_found FROM ${case_db}.events e
JOIN ${case_db}.keys_to_read k ON e.id = k.id
WHERE CAST(e.dt AS date) = DATE '2026-11-03';

-- query 6
-- @statement_stats=processedRows>0
SELECT count(*) AS matches_found FROM ${case_db}.events e
WHERE e.id = (SELECT max(id) FROM ${case_db}.keys_to_read);

-- query 7
-- @statement_stats=processedRows>0
SELECT count(*) AS matches_found FROM (
    SELECT dt, row_number() OVER (PARTITION BY dt ORDER BY id) AS rn
    FROM ${case_db}.events
) ranked JOIN ${case_db}.events e ON ranked.dt = e.dt
WHERE ranked.dt = '2026-11-03' AND ranked.rn = 1;
