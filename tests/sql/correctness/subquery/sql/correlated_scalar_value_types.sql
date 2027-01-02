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
WITH events(id, ts, precise) AS (
    VALUES (1, TIMESTAMP '2024-01-02 01:00:00.123456789 Asia/Tokyo', TIMESTAMP '2024-01-01 00:00:00.000000000001'),
           (2, TIMESTAMP '2024-01-01 10:00:00.987654321 UTC', TIMESTAMP '2024-01-01 00:00:00.000000000002')
)
SELECT x.id, (SELECT y.ts FROM events y WHERE y.id = x.id) AS zoned,
       (SELECT y.precise FROM events y WHERE y.id = x.id) AS precise
FROM (VALUES 1, 2, 3) x(id) ORDER BY x.id;
