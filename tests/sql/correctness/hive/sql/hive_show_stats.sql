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
-- @order_sensitive=true

-- The metastore stores three rows with amounts 3, 3 and 8.
-- query 1
SHOW STATS FOR hive.${hive_schema}.flat_orders;

-- query 2
SHOW STATS FOR (SELECT * FROM hive.${hive_schema}.flat_orders);

-- The selected partition has two rows, amounts 10 and 25, and one day.
-- query 3
SHOW STATS FOR (SELECT amount AS value_seen, ds AS value_seen
                FROM hive.${hive_schema}.orders WHERE ds = DATE '2026-01-01');
