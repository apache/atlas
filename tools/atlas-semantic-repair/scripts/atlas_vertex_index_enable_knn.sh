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
#
# Enables index.knn on an existing JanusGraph vertex index, without a reindex.
#
# index.knn is a final setting: it can't be changed on an existing index, only set when an index is created.
# _clone creates a new index from the same segment files (hard links: seconds, almost no extra disk) and
# accepts new settings, so the index is cloned to ${INDEX}_knn with index.knn=true, then cloned back to its
# original name (OpenSearch has no rename) with its aliases, which _clone doesn't copy. ${INDEX}_knn is kept as a backup.
#
# Atlas and the Semantic Indexer must be stopped. Without --confirm, only the checks run.
# Needs curl and python3 (not in the semantic-indexer Docker image: run it from a host that reaches OpenSearch).
# If OpenSearch requires a login or uses HTTPS with a private CA, put them in curl's config file $CURL_HOME/.curlrc
# (user = "admin:...", cacert = /path/ca.pem); not in OPENSEARCH_URL, which is printed.
#
# Environment:
#   OPENSEARCH_URL       default http://localhost:9200
#   VERTEX_INDEX         default janusgraph_vertex_index
#   ATLAS_URL            default http://localhost:21000; the script refuses to run while it answers
#   WAIT_TIMEOUT         default 10m, max wait for each clone to become green

set -Eeuo pipefail

OPENSEARCH_URL="${OPENSEARCH_URL:-http://localhost:9200}"
VERTEX_INDEX="${VERTEX_INDEX:-janusgraph_vertex_index}"
ATLAS_URL="${ATLAS_URL:-http://localhost:21000}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-10m}"
KNN_INDEX="${VERTEX_INDEX}_knn"
CONFIRM=false
ASSUME_YES=false

for arg in "$@"; do
  case "${arg}" in
    --confirm) CONFIRM=true ;;
    --yes)     ASSUME_YES=true ;;
    *) echo "Usage: $0 [--confirm [--yes]]" >&2; exit 2 ;;
  esac
done

if [ "${CONFIRM}" = "true" ] && [ "${ASSUME_YES}" != "true" ] && [ ! -t 0 ]; then
  echo "ERROR: deleting ${VERTEX_INDEX} must be confirmed on a terminal; without one, add --yes" >&2
  exit 2
fi

# prints the response body; fails (body on stderr) on HTTP errors
os() {
  local method="$1" path="$2" body="${3:-}"
  local args=(-sS -w '\n%{http_code}' -X "${method}")
  if [ -n "${body}" ]; then
    args+=(-H 'Content-Type: application/json' -d "${body}")
  fi

  local response code
  response=$(curl "${args[@]}" "${OPENSEARCH_URL}${path}")
  code="${response##*$'\n'}"
  response="${response%$'\n'*}"
  if [ "${code}" -ge 300 ]; then
    echo "ERROR: ${method} ${path} returned HTTP ${code}: ${response}" >&2
    return 1
  fi
  echo "${response}"
}

index_exists() {
  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' -I "${OPENSEARCH_URL}/$1") || true
  case "${code}" in
    200) return 0 ;;
    404) return 1 ;;
    000) echo "ERROR: cannot reach OpenSearch at ${OPENSEARCH_URL} (set OPENSEARCH_URL)" >&2; exit 1 ;;
    *)   echo "ERROR: HEAD /$1 returned HTTP ${code}" >&2; exit 1 ;;
  esac
}

json() {
  python3 -c "import sys,json; d=json.load(sys.stdin); print($1)"
}

knn_enabled() {
  os GET "/$1/_settings/index.knn" \
    | json "str(d.get('$1',{}).get('settings',{}).get('index',{}).get('knn','')).lower()=='true'"
}

doc_count() {
  os POST "/$1/_refresh" >/dev/null
  os GET "/$1/_count" | json "d['count']"
}

wait_green() {
  echo "==> Waiting for $1 to be green (timeout ${WAIT_TIMEOUT}) ..."
  # HTTP 200 once green; 408, with the current status, on timeout
  os GET "/_cluster/health/$1?wait_for_status=green&timeout=${WAIT_TIMEOUT}" >/dev/null
}

set_write_block() {
  os PUT "/$1/_settings" "{\"index.blocks.write\":$2}" >/dev/null
}

# --- checks (no changes) ---

# any answer, even a TLS or HTTP error, means Atlas may be up: only no connection (7) or a timeout (28) means stopped.
# -q (first) skips .curlrc, so OpenSearch's login isn't sent to Atlas
atlas_probe=0
curl -q -sk -o /dev/null --max-time 5 "${ATLAS_URL}" || atlas_probe=$?
if [ "${atlas_probe}" -ne 7 ] && [ "${atlas_probe}" -ne 28 ]; then
  echo "ERROR: Atlas may be running at ${ATLAS_URL} (curl exit code ${atlas_probe}). Stop Atlas and the Semantic Indexer first" \
       "(or set ATLAS_URL if this check targets the wrong host)." >&2
  exit 1
fi

if ! index_exists "${VERTEX_INDEX}"; then
  echo "ERROR: index ${VERTEX_INDEX} does not exist. Set VERTEX_INDEX to <index name>_vertex_index, where the index name is" \
       "atlas.graph.index.search.index-name (default janusgraph). Vertex indexes in this cluster:" >&2
  os GET "/_cat/indices/*_vertex_index?h=index" >&2 || true
  exit 1
fi

if [ "$(knn_enabled "${VERTEX_INDEX}")" = "True" ]; then
  echo "index.knn is already enabled on ${VERTEX_INDEX}: nothing to do."
  exit 0
fi

if index_exists "${KNN_INDEX}"; then
  echo "ERROR: ${KNN_INDEX} already exists (left by a previous run?). Inspect it, delete it, then rerun." >&2
  exit 1
fi

health=$(os GET "/_cluster/health/${VERTEX_INDEX}" | json "d['status']")
if [ "${health}" != "green" ]; then
  echo "ERROR: ${VERTEX_INDEX} is ${health}; _clone needs green. On a single node, set replicas to 0 first:" >&2
  echo "  curl -X PUT ${OPENSEARCH_URL}/${VERTEX_INDEX}/_settings -H 'Content-Type: application/json' -d '{\"index.number_of_replicas\":0}'" >&2
  exit 1
fi

source_count=$(doc_count "${VERTEX_INDEX}")
# _clone doesn't copy number_of_replicas (the target gets the cluster default), so pass the source's value
replicas=$(os GET "/${VERTEX_INDEX}/_settings/index.number_of_replicas" | json "list(d.values())[0]['settings']['index']['number_of_replicas']")
# _clone doesn't copy aliases either (JanusGraph adds one named after the index name): put them back on the final clone
aliases=$(os GET "/${VERTEX_INDEX}/_alias" | json "json.dumps(list(d.values())[0].get('aliases', {}))")
alias_names=$(echo "${aliases}" | json "', '.join(d) or 'none'")
echo "==> ${VERTEX_INDEX}: green, ${source_count} documents, ${replicas} replica(s), aliases: ${alias_names}, index.knn not enabled"

if [ "${CONFIRM}" != "true" ]; then
  cat <<EOF

Checks passed. With --confirm, this script will:
  1. block writes on ${VERTEX_INDEX} and clone it to ${KNN_INDEX} with index.knn=true
  2. check ${KNN_INDEX} is green, has index.knn and ${source_count} documents
  3. delete ${VERTEX_INDEX} and clone ${KNN_INDEX} back to ${VERTEX_INDEX}, with its aliases (${alias_names})
  4. check ${VERTEX_INDEX} again, and keep ${KNN_INDEX} (write-blocked) as a backup
EOF
  exit 0
fi

# --- step 1-2: knn copy; on failure or interrupt the original is unblocked and untouched ---

# handlers run in the main shell only: with set -E, a failing command substitution also runs the ERR trap in its subshell
restore_source() {
  [ "${BASH_SUBSHELL}" -eq 0 ] || return 0
  echo "ERROR: stopped before deleting ${VERTEX_INDEX}, which is unchanged. Inspect ${KNN_INDEX} if it exists, and delete it before rerunning." >&2
  set_write_block "${VERTEX_INDEX}" null || true
}
trap restore_source ERR
trap 'restore_source; exit 130' INT TERM

set_write_block "${VERTEX_INDEX}" true
os POST "/${VERTEX_INDEX}/_flush" >/dev/null

echo "==> Cloning ${VERTEX_INDEX} to ${KNN_INDEX} with index.knn=true ..."
os POST "/${VERTEX_INDEX}/_clone/${KNN_INDEX}" \
  "{\"settings\":{\"index.knn\":true,\"index.number_of_replicas\":${replicas},\"index.blocks.write\":null}}" >/dev/null
wait_green "${KNN_INDEX}"

knn_count=$(doc_count "${KNN_INDEX}")
if [ "$(knn_enabled "${KNN_INDEX}")" != "True" ] || [ "${knn_count}" != "${source_count}" ]; then
  echo "ERROR: ${KNN_INDEX} check failed (documents ${knn_count}/${source_count}, or index.knn missing)" >&2
  false
fi
echo "==> ${KNN_INDEX}: green, index.knn=true, ${knn_count} documents"

if [ "${ASSUME_YES}" != "true" ]; then
  echo
  echo "Next: DELETE ${VERTEX_INDEX}, then clone ${KNN_INDEX} back to it. Both indexes now:"
  os GET "/_cat/indices/${VERTEX_INDEX},${KNN_INDEX}?v&h=index,health,docs.count,pri.store.size,store.size"
  read -r -p "Type ${VERTEX_INDEX} to delete it (anything else aborts): " answer
  if [ "${answer}" != "${VERTEX_INDEX}" ]; then
    false
  fi
fi

trap - ERR INT TERM

# --- step 3-4: replace the original; from here ${KNN_INDEX} holds the only full copy ---

CLONE_BACK_BODY="{\"settings\":{\"index.number_of_replicas\":${replicas},\"index.blocks.write\":null},\"aliases\":${aliases}}"

replace_failed() {
  [ "${BASH_SUBSHELL}" -eq 0 ] || return 0
  cat >&2 <<EOF
ERROR: replacing ${VERTEX_INDEX} failed or was interrupted. ${KNN_INDEX} has all ${source_count} documents with index.knn=true.
Finish by hand:
  curl -X DELETE ${OPENSEARCH_URL}/${VERTEX_INDEX}     # only if a partial ${VERTEX_INDEX} exists
  curl -X PUT ${OPENSEARCH_URL}/${KNN_INDEX}/_settings -H 'Content-Type: application/json' -d '{"index.blocks.write":true}'
  curl -X POST ${OPENSEARCH_URL}/${KNN_INDEX}/_clone/${VERTEX_INDEX} -H 'Content-Type: application/json' -d '${CLONE_BACK_BODY}'
EOF
}
trap replace_failed ERR
trap 'replace_failed; exit 130' INT TERM

set_write_block "${KNN_INDEX}" true

echo "==> Deleting ${VERTEX_INDEX} and cloning ${KNN_INDEX} back to it ..."
os DELETE "/${VERTEX_INDEX}" >/dev/null
os POST "/${KNN_INDEX}/_clone/${VERTEX_INDEX}" "${CLONE_BACK_BODY}" >/dev/null
wait_green "${VERTEX_INDEX}"

final_count=$(doc_count "${VERTEX_INDEX}")
if [ "$(knn_enabled "${VERTEX_INDEX}")" != "True" ] || [ "${final_count}" != "${source_count}" ]; then
  echo "ERROR: ${VERTEX_INDEX} check failed (documents ${final_count}/${source_count}, or index.knn missing)" >&2
  false
fi

trap - ERR INT TERM

cat <<EOF
==> Done: ${VERTEX_INDEX} has index.knn=true, ${final_count} documents and aliases: ${alias_names}.

Next:
  1. set atlas.graph.index.search.opensearch.create.ext.knn=true in atlas-application.properties
  2. start Atlas, run atlas_semantic_repair.sh, then start the Semantic Indexer
  3. once search is verified, delete the backup: curl -X DELETE ${OPENSEARCH_URL}/${KNN_INDEX}
EOF
