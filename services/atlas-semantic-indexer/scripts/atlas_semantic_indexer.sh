#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

# Layout of the semantic-indexer tarball: bin/, conf/ (logback), lib/ (indexer jar and all its dependencies).
# ATLAS_CONF is the directory with atlas-application.properties (default: conf/ of the tarball).
INDEXER_HOME="${ATLAS_SEMANTIC_INDEXER_HOME:-$(cd "$(dirname "$0")/.." && pwd)}"
ATLAS_CONF="${ATLAS_CONF:-${INDEXER_HOME}/conf}"
LOGBACK_FILE="${ATLAS_SEMANTIC_INDEXER_LOGBACK:-${INDEXER_HOME}/conf/atlas-semantic-indexer-logback.xml}"
# like ATLAS_SERVER_HEAP / ATLAS_SERVER_OPTS in atlas-env.sh
ATLAS_SEMANTIC_INDEXER_HEAP="${ATLAS_SEMANTIC_INDEXER_HEAP:--Xms512m -Xmx1g}"
ATLAS_SEMANTIC_INDEXER_OPTS="${ATLAS_SEMANTIC_INDEXER_OPTS:-}"

# like the Atlas server launcher: hbase-site.xml (HBase storage backend) from HBASE_CONF_DIR, default <ATLAS_HOME>/hbase/conf
HBASE_CONF_DIR="${HBASE_CONF_DIR:-${ATLAS_HOME:-${INDEXER_HOME}}/hbase/conf}"
CONF_CLASSPATH="${ATLAS_CONF}:${INDEXER_HOME}/conf"
if [ -d "${HBASE_CONF_DIR}" ]; then
  CONF_CLASSPATH="${CONF_CLASSPATH}:${HBASE_CONF_DIR}"
fi

JVM_OPENS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED"

exec java ${ATLAS_SEMANTIC_INDEXER_HEAP} ${ATLAS_SEMANTIC_INDEXER_OPTS} ${JVM_OPENS} \
  -Dlogback.configurationFile="${LOGBACK_FILE}" \
  -Datlas.home="${INDEXER_HOME}" \
  -Datlas.conf="${ATLAS_CONF}" \
  -cp "${CONF_CLASSPATH}:${INDEXER_HOME}/lib/*" \
  org.apache.atlas.semantic.indexer.SemanticIndexer "$@"
