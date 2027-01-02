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
-- @order_sensitive=true
SELECT id, max_by(ts, id) OVER w AS payload, min_by(id, ts) OVER w AS earliest,
       max_by(id, ts) OVER w AS latest, (max(ts, 2) OVER w)[1] AS maximum_value,
       (min(ts, 2) OVER w)[1] AS minimum_value,
       cardinality(array_agg(ts) OVER w) AS members,
       any_value(ts) OVER w IS NULL AS all_null
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.000000001 Asia/Tokyo'),
    (2, TIMESTAMP '2024-01-01 02:00:00.000000002 UTC'),
    (3, TIMESTAMP '2024-01-01 03:00:00.000000003 UTC'),
    (4, NULL)
) t(id, ts)
WINDOW w AS (ORDER BY id ROWS UNBOUNDED PRECEDING) ORDER BY id;

-- query 2
-- @order_sensitive=true
SELECT id, max_by(ts, id) OVER w AS payload, min_by(id, ts) OVER w AS earliest,
       max_by(id, ts) OVER w AS latest, (max(ts, 2) OVER w)[1] AS maximum_value,
       (min(ts, 2) OVER w)[1] AS minimum_value,
       cardinality(array_agg(ts) OVER w) AS members,
       any_value(ts) OVER w IS NULL AS all_null
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.000000001 Asia/Tokyo'),
    (2, TIMESTAMP '2024-01-01 02:00:00.000000002 UTC'),
    (3, TIMESTAMP '2024-01-01 03:00:00.000000003 UTC'),
    (4, NULL)
) t(id, ts)
WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id;

-- query 3
-- @order_sensitive=true
SELECT id, max_by(DISTINCT ts, id) OVER w AS payload,
       min_by(DISTINCT id, ts) OVER w AS earliest,
       (max(DISTINCT ts, 2) OVER w)[1] AS maximum_value,
       cardinality(array_agg(DISTINCT ts) OVER w) AS members,
       any_value(DISTINCT ts) OVER w IS NULL AS all_null
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.000000001 Asia/Tokyo'),
    (2, TIMESTAMP '2024-01-01 02:00:00.000000002 UTC'),
    (3, TIMESTAMP '2024-01-01 03:00:00.000000003 UTC'),
    (4, NULL)
) t(id, ts)
WINDOW w AS (ORDER BY id ROWS 1 PRECEDING) ORDER BY id;

-- query 4
-- @order_sensitive=true
SELECT id, max_by(id, u) OVER w AS uuid_id, min_by(id, ip) OVER w AS ip_id,
       to_hex((max(x, 2) OVER w)[1]) AS greatest,
       to_hex((array_agg(x) OVER w)[1]) AS first_bin
FROM (VALUES
    (1, UUID '00000000-0000-0000-0000-000000000001', IPADDRESS '2001:db8::1', X'00'),
    (2, UUID 'ff000000-0000-0000-0000-000000000000', IPADDRESS 'fe80::1', X'FF')
) t(id, u, ip, x)
WINDOW w AS (ORDER BY id ROWS 1 PRECEDING) ORDER BY id;
