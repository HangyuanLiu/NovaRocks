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
SELECT max_by(id, u) AS max_uuid, min_by(id, u) AS min_uuid,
       max_by(id, ip) AS max_ip, min_by(id, ip) AS min_ip,
       max(u, 2)[1] AS first_uuid, min(ip, 2)[1] AS first_ip
FROM (VALUES
    (1, UUID '00000000-0000-0000-0000-000000000001', IPADDRESS '2001:db8::1'),
    (2, UUID 'ff000000-0000-0000-0000-000000000000', IPADDRESS 'fe80::1'),
    (3, UUID '7f000000-0000-0000-0000-000000000000', IPADDRESS '3000::1')
) t(id, u, ip);

-- query 2
SELECT max_by(id, k) AS padded, min_by(id, k) AS control,
       max_by(id, x) AS max_finite, min_by(id, x) AS min_finite,
       min_by(id, ROW(1, n)) AS min_row, max_by(id, ARRAY[n]) AS max_array
FROM (VALUES (1, CAST('a' AS CHAR(2)), 7e0, 3),
             (2, CAST('a' || chr(1) AS CHAR(2)), nan(), NULL)) t(id, k, x, n);

-- query 3
SELECT max_by(id, x) AS longest, min_by(id, x) AS shortest,
       to_hex(any_value(x) FILTER (WHERE id = 1)) AS empty_value,
       to_hex(max(x, 4)[2]) AS second_value,
       to_hex(array_agg(x ORDER BY id DESC)[1]) AS third_value,
       cardinality(array_agg(DISTINCT x)) AS unique_count
FROM (VALUES (1, X''), (2, X'00'), (3, X'FF'), (4, X'FF00')) t(id, x);

-- query 4
SELECT max_by(id, ts) AS latest, min_by(id, ts) AS earliest,
       max_by(ts, id) AS payload, min(ts, 3)[1] AS minimum_value,
       max(ts, 3)[1] AS maximum_value, array_agg(ts ORDER BY ts)[2] AS later_value,
       any_value(ts) FILTER (WHERE id = 1) AS first_value
FROM (VALUES (1, TIMESTAMP '2024-01-01 00:00:00.0000001'),
             (2, TIMESTAMP '2024-01-01 00:00:00.0000002')) t(id, ts);

-- query 5
SELECT max_by(id, ts) AS latest, min_by(id, ts) AS earliest,
       max_by(ts, id) AS payload, min(ts, 3)[1] AS minimum_value,
       max(ts, 3)[1] AS maximum_value, array_agg(ts ORDER BY ts)[2] AS later_value,
       any_value(ts) FILTER (WHERE id = 1) AS first_value
FROM (VALUES (1, TIMESTAMP '2024-01-01 00:00:00.000000001'),
             (2, TIMESTAMP '2024-01-01 00:00:00.000000002')) t(id, ts);

-- query 6
SELECT max_by(id, ts) AS latest, min_by(id, ts) AS earliest,
       max_by(ts, id) AS payload, min(ts, 3)[1] AS minimum_value,
       max(ts, 3)[1] AS maximum_value, array_agg(ts ORDER BY ts)[2] AS later_value,
       any_value(ts) FILTER (WHERE id = 1) AS first_value
FROM (VALUES (1, TIMESTAMP '2024-01-01 00:00:00.000000000001'),
             (2, TIMESTAMP '2024-01-01 00:00:00.000000000002')) t(id, ts);

-- query 7
SELECT max_by(id, ts) AS latest, min_by(id, t) AS earliest,
       max_by(t, ts) AS clock_value, min_by(ts, t) AS instant_value,
       max(ts, 3)[1] AS last_ts, min(t, 3)[1] AS first_t,
       array_agg(t ORDER BY ts)[1] AS ordered_clock,
       any_value(ts) FILTER (WHERE id = 2) AS second_value
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00 Asia/Tokyo', TIME '10:00:00 +09:00'),
    (2, TIMESTAMP '2024-01-01 02:00:00 UTC', TIME '02:00:00 +00:00')
) v(id, ts, t);

-- query 8
SELECT max_by(id, ts) AS latest, min_by(id, t) AS earliest,
       max_by(t, ts) AS clock_value, min_by(ts, t) AS instant_value,
       max(ts, 3)[1] AS last_ts, min(t, 3)[1] AS first_t,
       array_agg(t ORDER BY ts)[1] AS ordered_clock,
       any_value(ts) FILTER (WHERE id = 2) AS second_value
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.001 Asia/Tokyo', TIME '10:00:00.001 +09:00'),
    (2, TIMESTAMP '2024-01-01 02:00:00.001 UTC', TIME '02:00:00.001 +00:00')
) v(id, ts, t);

-- query 9
SELECT max_by(id, ts) AS latest, min_by(id, t) AS earliest,
       max_by(t, ts) AS clock_value, min_by(ts, t) AS instant_value,
       max(ts, 3)[1] AS last_ts, min(t, 3)[1] AS first_t,
       array_agg(t ORDER BY ts)[1] AS ordered_clock,
       any_value(ts) FILTER (WHERE id = 2) AS second_value
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.000001 Asia/Tokyo', TIME '10:00:00.000001 +09:00'),
    (2, TIMESTAMP '2024-01-01 02:00:00.000001 UTC', TIME '02:00:00.000001 +00:00')
) v(id, ts, t);

-- query 10
SELECT max_by(id, ts) AS latest, min_by(id, t) AS earliest,
       max_by(t, ts) AS clock_value, min_by(ts, t) AS instant_value,
       max(ts, 3)[1] AS last_ts, min(t, 3)[1] AS first_t,
       array_agg(t ORDER BY ts)[1] AS ordered_clock,
       any_value(ts) FILTER (WHERE id = 2) AS second_value
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.000000001 Asia/Tokyo', TIME '10:00:00.000000001 +09:00'),
    (2, TIMESTAMP '2024-01-01 02:00:00.000000001 UTC', TIME '02:00:00.000000001 +00:00')
) v(id, ts, t);

-- query 11
SELECT max_by(id, ts) AS latest, min_by(id, t) AS earliest,
       max_by(t, ts) AS clock_value, min_by(ts, t) AS instant_value,
       max(ts, 3)[1] AS last_ts, min(t, 3)[1] AS first_t,
       array_agg(t ORDER BY ts)[1] AS ordered_clock,
       any_value(ts) FILTER (WHERE id = 2) AS second_value
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.000000000001 Asia/Tokyo', TIME '10:00:00.000000000001 +09:00'),
    (2, TIMESTAMP '2024-01-01 02:00:00.000000000001 UTC', TIME '02:00:00.000000000001 +00:00')
) v(id, ts, t);

-- query 12
SELECT cardinality(max(ts, 3)) AS both_values,
       cardinality(array_agg(DISTINCT ts)) AS distinct_instants,
       count(DISTINCT timezone_hour(ts)) AS offsets
FROM (VALUES TIMESTAMP '2024-01-02 01:00:00 Asia/Tokyo',
             TIMESTAMP '2024-01-01 16:00:00 UTC') t(ts);

-- query 13
-- @order_sensitive=true
SELECT id % 2 AS g, min_by(ts, id) AS first_value, max_by(ts, id) AS last_value,
       max_by(id, ts) FILTER (WHERE id < 4) AS maximum_id,
       max(DISTINCT ts, 2)[1] AS largest, min(DISTINCT ts, 2)[1] AS smallest,
       min_by(DISTINCT id, ts) AS minimum_id,
       any_value(DISTINCT ts) FILTER (WHERE id <= 2) AS representative,
       (max(ts, 2) FILTER (WHERE id <= 2))[1] AS filtered_top,
       (array_agg(ts ORDER BY id) FILTER (WHERE id >= 3))[1] AS filtered_element,
       cardinality(array_agg(DISTINCT ts)) AS unique_count
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.000000001 Asia/Tokyo'),
    (2, TIMESTAMP '2024-01-01 02:00:00.000000002 UTC'),
    (3, TIMESTAMP '2024-01-01 03:00:00.000000003 UTC'),
    (4, NULL)
) t(id, ts)
GROUP BY id % 2 ORDER BY g;

-- query 14
SELECT max_by(id, ROW(1, ts)) AS row_id, min_by(id, ARRAY[ts]) AS array_id,
       max(ROW(1, ts), 2)[1][2] AS row_value, min(ARRAY[ts], 2)[1][1] AS array_value,
       max_by(MAP(ARRAY[1], ARRAY[ts]), id)[1] AS map_value,
       array_agg(ROW(ts, id) ORDER BY ts)[1][1] AS first_ts,
       (arbitrary(ARRAY[ts]) FILTER (WHERE id = 2))[1] AS second_ts
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.000000001 Asia/Tokyo'),
    (2, TIMESTAMP '2024-01-01 02:00:00.000000002 UTC'),
    (3, TIMESTAMP '2024-01-01 03:00:00.000000003 UTC'),
    (4, NULL)
) t(id, ts)
WHERE ts IS NOT NULL;

-- query 15
SELECT any_value(ts) AS representative, max_by(id, ts) AS winner,
       min_by(ts, id) AS payload, max(ts, 2) IS NULL AS no_top,
       min(ts, 2) IS NULL AS no_bottom, cardinality(array_agg(ts)) AS elements
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.000000001 Asia/Tokyo'),
    (2, TIMESTAMP '2024-01-01 02:00:00.000000002 UTC'),
    (3, TIMESTAMP '2024-01-01 03:00:00.000000003 UTC'),
    (4, NULL)
) t(id, ts)
WHERE id = 4;

-- query 16
SELECT any_value(ts) AS representative, max_by(id, ts) AS winner,
       min_by(ts, id) AS payload, max(ts, 2) IS NULL AS no_top,
       min(ts, 2) IS NULL AS no_bottom, cardinality(array_agg(ts)) AS elements
FROM (VALUES
    (1, TIMESTAMP '2024-01-01 10:00:00.000000001 Asia/Tokyo'),
    (2, TIMESTAMP '2024-01-01 02:00:00.000000002 UTC'),
    (3, TIMESTAMP '2024-01-01 03:00:00.000000003 UTC'),
    (4, NULL)
) t(id, ts)
WHERE FALSE;

-- query 17
SELECT * FROM (VALUES
    ('x', 1, TIMESTAMP '2024-01-01 10:00:00.000000001 Asia/Tokyo'),
    ('x', 2, TIMESTAMP '2024-01-01 02:00:00.000000002 UTC')
) t(bucket, id, ts) PIVOT (max_by(ts, id) FOR bucket IN ('x' AS latest));

-- query 18
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT max_by(1, JSON '1');

-- query 19
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT min_by(1, ROW(JSON '1'));

-- query 20
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT max_by(1, MAP(ARRAY[1], ARRAY[2]));

-- query 21
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT min(MAP(ARRAY[1], ARRAY[2]));

-- query 22
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT max(ARRAY[JSON '1'], 2);

-- query 23
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT min(ROW(JSON '1'), 2);

-- query 24
CREATE TABLE ${case_db}.event_groups (part_id INTEGER, i INTEGER)
WITH (format_version = 3, partitioning = ARRAY['part_id']);

-- query 25
-- @expect_update_count=3072
INSERT INTO ${case_db}.event_groups
SELECT p, i FROM UNNEST(sequence(1, 6)) parts(p)
CROSS JOIN UNNEST(sequence(1, 512)) items(i);

-- query 26
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
-- @order_sensitive=true
SELECT json_format(j) AS doc, ts, count(*) AS n
FROM (
    SELECT CAST(i % 2 AS JSON) AS j,
           IF(i % 2 = 0, TIMESTAMP '2024-01-01 10:00:00.000000001 Asia/Tokyo',
                         TIMESTAMP '2024-01-01 02:00:00.000000002 UTC') AS ts
    FROM ${case_db}.event_groups
) events GROUP BY j, ts ORDER BY doc;
