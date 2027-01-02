# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# This Dockerfile is used only by docker/fixture-inputs/provision.py. Its
# SPARK_BASE and artifacts/ come from the centralized creation recipe.
# Existing writers are used without environment preflight.
ARG SPARK_BASE
FROM --platform=linux/amd64 ${SPARK_BASE}

# The provisioner checks the size and digest of both JARs against versions.json
# when assembling this context, including on a cache hit.
COPY --chmod=0644 artifacts/paimon-spark.jar artifacts/paimon-s3.jar /opt/spark/jars/

USER spark
