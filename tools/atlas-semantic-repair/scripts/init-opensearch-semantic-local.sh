#!/usr/bin/env bash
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
# Provision a local OpenSearch embedding model for Atlas semantic search (shipped in the semantic-indexer tarball's bin/).
# The ingest pipeline and the embedding mapping are created by the Semantic Indexer when it starts.
# Needs curl and python3. If OpenSearch requires a login or uses HTTPS with a private CA, put them in curl's config
# file $CURL_HOME/.curlrc (user = "admin:...", cacert = /path/ca.pem); not in OPENSEARCH_URL, which is printed.
#
# Reuses a DEPLOYED model in OpenSearch with the same MODEL_NAME (search + GET verify), else deploys a registered one.
# Otherwise registers a new model. Pass --force to always register a new model.
# Atlas finds the model by name (atlas.semantic.model.name), so nothing has to be copied to its configuration.
#
# Usage:
#   bin/init-opensearch-semantic-local.sh
#   bin/init-opensearch-semantic-local.sh --force
#   OPENSEARCH_URL=http://localhost:9200 EMBEDDING_DIMENSION=384 bin/init-opensearch-semantic-local.sh
set -euo pipefail

# Register and deploy are retried while OpenSearch is out of ML resources; waits grow linearly (10 s, 20 s, ...).
ML_RETRY_MAX_ATTEMPTS="${ML_RETRY_MAX_ATTEMPTS:-6}"
ML_RETRY_SLEEP_SEC="${ML_RETRY_SLEEP_SEC:-10}"
# max time of one HTTP call, so that a hung OpenSearch doesn't hang the script
CURL_MAX_TIME_SEC="${CURL_MAX_TIME_SEC:-60}"

wait_for_opensearch() {
  local url="${1:?OpenSearch URL required}"
  echo "==> Waiting for OpenSearch at ${url} ..."
  for _ in $(seq 1 60); do
    if curl -sf -m "${CURL_MAX_TIME_SEC}" "${url}/_cluster/health?wait_for_status=yellow&timeout=1s" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "OpenSearch is not reachable or not yellow at ${url}"
  exit 1
}

put_cluster_setting() {
  local url="${1:?OpenSearch URL required}"
  local setting="${2:?Setting required}"
  local value="${3:?Value required}"

  echo "==> Setting persistent cluster setting ${setting}=${value}"
  curl -sf -m "${CURL_MAX_TIME_SEC}" -X PUT "${url}/_cluster/settings" -H "Content-Type: application/json" \
    -d "{\"persistent\":{\"${setting}\":${value}}}" >/dev/null
}

# without it OpenSearch refuses to deploy a model on a cluster without dedicated ML nodes (e.g. one docker node)
allow_ml_on_data_nodes_without_ml_nodes() {
  local url="${1:?OpenSearch URL required}"

  if ! curl -sf -m "${CURL_MAX_TIME_SEC}" "${url}/_nodes?filter_path=nodes.*.roles" | grep -q '"ml"'; then
    put_cluster_setting "${url}" plugins.ml_commons.only_run_on_ml_node false
  fi
}

print_atlas_config_guide() {
  local model_name="${1:?Model name required}"
  local dimension="${2:?Embedding dimension required}"

  cat <<EOF

Set these in atlas-application.properties (of both Atlas and the Semantic Indexer):

atlas.semantic.enabled=true
atlas.semantic.model.name=${model_name}
atlas.semantic.embedding.dimension=${dimension}

The Semantic Indexer creates the ingest pipeline and the embedding mapping when it starts.
EOF
}

# Returns 1 with the task's error in ML_TASK_ERROR when the task fails.
wait_for_ml_task() {
  local url="${1:?OpenSearch URL required}"
  local task_id="${2:?Task id required}"
  local result_var="${3:?Result variable name required}"

  echo "==> Waiting for ML task ${task_id} ..."
  # not named model_id: a local with the caller's result_var name would swallow the printf -v below
  local task_model_id=""
  for _ in $(seq 1 120); do
    local task_response
    task_response=$(curl -sf -m "${CURL_MAX_TIME_SEC}" "${url}/_plugins/_ml/tasks/${task_id}" || true)
    local state
    state=$(echo "${task_response}" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('state',''))" 2>/dev/null || echo "")
    if [ "${state}" = "COMPLETED" ]; then
      task_model_id=$(echo "${task_response}" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('model_id',''))")
      break
    fi
    if [ "${state}" = "FAILED" ]; then
      ML_TASK_ERROR=$(echo "${task_response}" | python3 -c "import sys,json; print(json.load(sys.stdin).get('error',''))" 2>/dev/null || echo "${task_response}")
      return 1
    fi
    sleep 3
  done

  if [ -z "${task_model_id}" ]; then
    echo "Timed out waiting for ML task ${task_id}"
    exit 1
  fi

  printf -v "${result_var}" '%s' "${task_model_id}"
}

# ML Commons refuses work when the node is out of resources: HTTP 429 (rejected or too many running tasks), or
# HTTP 200 and a task that fails with "<name> Circuit Breaker is open" (JVM heap, native memory or disk threshold).
is_ml_resource_error() {
  echo "${1:-}" | grep -qiE 'Circuit Breaker is open|Too Many Requests|rejected execution|rejected_execution'
}

# POSTs an ML Commons request that starts a task (register or deploy) and waits for the task, retrying while
# OpenSearch is out of ML resources or unavailable (HTTP 503). Sets result_var to the task's model_id.
run_ml_task_with_retry() {
  local url="${1:?OpenSearch URL required}"
  local path="${2:?Request path required}"
  local body="${3:-}"
  local operation="${4:?Operation name required}"
  local result_var="${5:?Result variable name required}"

  # not named task_model_id: wait_for_ml_task declares a local with that name
  local attempt error="" ml_task_model_id=""
  for attempt in $(seq 1 "${ML_RETRY_MAX_ATTEMPTS}"); do
    local curl_args=(-s -m "${CURL_MAX_TIME_SEC}" -w '\n%{http_code}' -X POST "${url}${path}" -H "Content-Type: application/json")
    if [ -n "${body}" ]; then
      curl_args+=(-d "${body}")
    fi
    local response http_code
    response=$(curl "${curl_args[@]}" || true)
    http_code="${response##*$'\n'}"
    response="${response%$'\n'*}"

    if [ "${http_code}" = "429" ] || [ "${http_code}" = "503" ]; then
      error="HTTP ${http_code}: ${response}"
    elif [ "${http_code}" != "200" ]; then
      echo "${operation} failed (HTTP ${http_code:-none}): ${response}"
      return 1
    else
      local task_id
      task_id=$(echo "${response}" | python3 -c "import sys,json; print(json.load(sys.stdin).get('task_id',''))" 2>/dev/null || true)
      if [ -z "${task_id}" ]; then
        echo "${operation} failed: ${response}"
        return 1
      fi
      if wait_for_ml_task "${url}" "${task_id}" ml_task_model_id; then
        printf -v "${result_var}" '%s' "${ml_task_model_id}"
        return 0
      fi
      error="${ML_TASK_ERROR}"
      if ! is_ml_resource_error "${error}"; then
        echo "${operation} failed: ${error}"
        return 1
      fi
    fi

    if [ "${attempt}" -lt "${ML_RETRY_MAX_ATTEMPTS}" ]; then
      local sleep_sec=$((ML_RETRY_SLEEP_SEC * attempt))
      echo "==> ${operation}: OpenSearch is out of ML resources or unavailable (attempt ${attempt}/${ML_RETRY_MAX_ATTEMPTS}); retrying in ${sleep_sec} s: ${error}"
      sleep "${sleep_sec}"
    fi
  done

  cat <<EOF
${operation} failed after ${ML_RETRY_MAX_ATTEMPTS} attempts, OpenSearch is still out of ML resources or unavailable: ${error}
Check the OpenSearch JVM heap (OPENSEARCH_JAVA_OPTS; the model needs about 1 GB) and the circuit breaker thresholds
plugins.ml_commons.jvm_heap_memory_threshold, native_memory_threshold and disk_free_space_threshold.
EOF
  return 1
}

get_ml_model_state() {
  local url="${1:?OpenSearch URL required}"
  local model_id="${2:?Model id required}"

  curl -sf -m "${CURL_MAX_TIME_SEC}" "${url}/_plugins/_ml/models/${model_id}" 2>/dev/null | python3 -c "
import sys, json
try:
    doc = json.load(sys.stdin)
except Exception:
    sys.exit(1)
print(doc.get('model_state', ''))
" 2>/dev/null || true
}

# the deploy task completes once the model is deployed on its nodes; this confirms the model state
wait_for_model_deployed() {
  local url="${1:?OpenSearch URL required}"
  local model_id="${2:?Model id required}"

  echo "==> Waiting for model ${model_id} to be deployed ..."
  local state=""
  for _ in $(seq 1 120); do
    state=$(get_ml_model_state "${url}" "${model_id}")
    if [ "${state}" = "DEPLOYED" ]; then
      return 0
    fi
    if [ "${state}" = "DEPLOY_FAILED" ]; then
      echo "Model ${model_id} failed to deploy; the DEPLOY_MODEL task in ${url}/_plugins/_ml/tasks/_search has the error"
      exit 1
    fi
    sleep 3
  done

  echo "Timed out waiting for model ${model_id} to be deployed (state: ${state})"
  exit 1
}

# Prints the id of the newest model named model_name in one of the states (comma-separated), or nothing when there is
# none. Exits when the lookup itself fails: taking a busy or unreachable OpenSearch for "no model" would register a
# duplicate model (more storage, and inference memory once deployed).
find_local_model_id() {
  local url="${1:?OpenSearch URL required}"
  local model_name="${2:?Model name required}"
  local states="${3:?Model states required}"

  local states_json
  states_json=$(python3 -c "import json,sys; print(json.dumps(sys.argv[1].split(',')))" "${states}")

  local response
  if ! response=$(curl -s -m "${CURL_MAX_TIME_SEC}" -w '\n%{http_code}' -X POST "${url}/_plugins/_ml/models/_search" \
    -H "Content-Type: application/json" \
    -d "{
      \"query\": {
        \"bool\": {
          \"filter\": [
            { \"term\": { \"name.keyword\": \"${model_name}\" } },
            { \"terms\": { \"model_state\": ${states_json} } }
          ],
          \"must_not\": [
            { \"exists\": { \"field\": \"chunk_number\" } }
          ]
        }
      },
      \"size\": 1,
      \"sort\": [{ \"created_time\": { \"order\": \"desc\" } }]
    }" 2>/dev/null); then
    echo "Model lookup failed: no answer from ${url}/_plugins/_ml/models/_search" >&2
    exit 1
  fi

  local http_code="${response##*$'\n'}"
  local body="${response%$'\n'*}"

  # a cluster where no model was ever registered has no model index yet
  if [ "${http_code}" = "404" ] && [[ "${body}" == *index_not_found_exception* ]]; then
    return 0
  fi
  if [[ "${http_code}" != 2* ]]; then
    echo "Model lookup failed: HTTP ${http_code} from ${url}/_plugins/_ml/models/_search: ${body}" >&2
    exit 1
  fi

  local candidate_id
  if ! candidate_id=$(echo "${body}" | python3 -c "
import sys, json
hits = json.load(sys.stdin)['hits']['hits']
print(hits[0]['_id'] if hits else '')
" 2>/dev/null); then
    echo "Model lookup failed: unexpected response from ${url}/_plugins/_ml/models/_search: ${body}" >&2
    exit 1
  fi

  if [ -z "${candidate_id}" ]; then
    return 0
  fi

  local state
  state=$(get_ml_model_state "${url}" "${candidate_id}")
  if [ -z "${state}" ]; then
    echo "Model lookup failed: could not read the state of model ${candidate_id} from ${url}/_plugins/_ml/models/${candidate_id}" >&2
    exit 1
  fi
  if [[ ",${states}," == *",${state},"* ]]; then
    echo "${candidate_id}"
  fi
}

deploy_local_model() {
  local url="${1:?OpenSearch URL required}"
  local model_id="${2:?Model id required}"

  echo "==> Deploying model ${model_id} ..."
  local deployed_model_id=""
  run_ml_task_with_retry "${url}" "/_plugins/_ml/models/${model_id}/_deploy" "" \
    "Deploying model ${model_id}" deployed_model_id
  wait_for_model_deployed "${url}" "${model_id}"
  echo "==> Model deployed: ${model_id}"
}

# register_body: the request body of POST /_plugins/_ml/models/_register
resolve_local_embedding_model_id() {
  local url="${1:?OpenSearch URL required}"
  local model_name="${2:?Model name required}"
  local register_body="${3:?Register request body required}"
  local force_register="${4:-false}"
  local result_var="${5:?Result variable name required}"

  local model_id=""

  if [ "${force_register}" != "true" ]; then
    model_id=$(find_local_model_id "${url}" "${model_name}" DEPLOYED)
    if [ -n "${model_id}" ]; then
      echo "==> Reusing deployed ML model ${model_id} (${model_name})"
      printf -v "${result_var}" '%s' "${model_id}"
      return 0
    fi

    # e.g. a deploy that failed or ran out of retries: deploy it again instead of downloading the model again
    model_id=$(find_local_model_id "${url}" "${model_name}" REGISTERED,DEPLOY_FAILED,UNDEPLOYED,PARTIALLY_DEPLOYED)
    if [ -n "${model_id}" ]; then
      echo "==> Deploying registered ML model ${model_id} (${model_name})"
      deploy_local_model "${url}" "${model_id}"
      printf -v "${result_var}" '%s' "${model_id}"
      return 0
    fi
    echo "==> No model named '${model_name}' in OpenSearch; registering a new model ..."
  else
    echo "==> --force: registering and deploying a new local embedding model ..."
  fi

  # register and deploy separately, so a failed deploy is retried without downloading the model again
  echo "==> Registering local embedding model (${model_name}) ..."
  run_ml_task_with_retry "${url}" "/_plugins/_ml/models/_register" "${register_body}" \
    "Registering model ${model_name}" model_id
  deploy_local_model "${url}" "${model_id}"
  printf -v "${result_var}" '%s' "${model_id}"
}

OPENSEARCH_URL="${OPENSEARCH_URL:-http://localhost:9200}"
MODEL_NAME="${MODEL_NAME:-huggingface/sentence-transformers/paraphrase-MiniLM-L3-v2}"
MODEL_VERSION="${MODEL_VERSION:-1.0.1}"
EMBEDDING_DIMENSION="${EMBEDDING_DIMENSION:-384}"
FORCE_REGISTER="${FORCE_REGISTER:-false}"
# Optional, e.g. for clusters without internet: the model zip on an internal server (http(s):// or file:// on the
# OpenSearch nodes) and its SHA-256. Without them OpenSearch downloads the pretrained model MODEL_NAME itself.
MODEL_URL="${MODEL_URL:-}"
MODEL_HASH="${MODEL_HASH:-}"

usage() {
  cat <<EOF
Usage: $(basename "$0") [--force]

Ensures a local OpenSearch ML embedding model named ${MODEL_NAME} is deployed.

Options:
  -f, --force   Always register and deploy a new model. Atlas keeps using the oldest deployed model
                with the name until that one is undeployed.

Default (no --force):
  - Search OpenSearch for a DEPLOYED model named ${MODEL_NAME}, verify with
    GET /_plugins/_ml/models/{id}, and reuse it when found.
  - Otherwise deploy a registered model with that name (e.g. after a failed deploy), or register and deploy a new one.

Environment:
  MODEL_URL, MODEL_HASH            Register the model zip at MODEL_URL (SHA-256 MODEL_HASH) instead of the pretrained one
  FORCE_REGISTER=true              Same as --force
  ATLAS_SEMANTIC_FORCE_INIT=true   Used by run-atlas-semantic.sh to pass --force
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    -f|--force)
      FORCE_REGISTER=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [ -n "${MODEL_URL}" ] && [ -z "${MODEL_HASH}" ]; then
  echo "MODEL_HASH (SHA-256 of the zip at MODEL_URL) is required with MODEL_URL" >&2
  exit 1
fi

wait_for_opensearch "${OPENSEARCH_URL}"

allow_ml_on_data_nodes_without_ml_nodes "${OPENSEARCH_URL}"

if [ -n "${MODEL_URL}" ]; then
  put_cluster_setting "${OPENSEARCH_URL}" plugins.ml_commons.allow_registering_model_via_url true
  if [[ "${MODEL_URL}" == file://* ]]; then
    put_cluster_setting "${OPENSEARCH_URL}" plugins.ml_commons.allow_registering_model_via_local_file true
  fi
  REGISTER_BODY="{
    \"name\": \"${MODEL_NAME}\",
    \"version\": \"${MODEL_VERSION}\",
    \"model_format\": \"TORCH_SCRIPT\",
    \"function_name\": \"TEXT_EMBEDDING\",
    \"model_config\": {
      \"model_type\": \"bert\",
      \"embedding_dimension\": ${EMBEDDING_DIMENSION},
      \"framework_type\": \"sentence_transformers\"
    },
    \"url\": \"${MODEL_URL}\",
    \"model_content_hash_value\": \"${MODEL_HASH}\"
  }"
else
  REGISTER_BODY="{\"name\":\"${MODEL_NAME}\",\"version\":\"${MODEL_VERSION}\",\"model_format\":\"TORCH_SCRIPT\"}"
fi

resolve_local_embedding_model_id \
  "${OPENSEARCH_URL}" \
  "${MODEL_NAME}" \
  "${REGISTER_BODY}" \
  "${FORCE_REGISTER}" \
  MODEL_ID

print_atlas_config_guide "${MODEL_NAME}" "${EMBEDDING_DIMENSION}"
