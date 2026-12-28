/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.atlas.semantic;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.atlas.ApplicationProperties;
import org.apache.atlas.AtlasConfiguration;
import org.apache.atlas.utils.AtlasJson;
import org.apache.http.HttpHost;
import org.apache.http.client.config.RequestConfig;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.atlas.semantic.OpenSearchSemanticStore.SEMANTIC_EMBEDDING_FIELD;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

public class OpenSearchSemanticStoreTest {
    private static final VectorSearchFilter    NO_FILTER = new VectorSearchFilter(Collections.emptySet(), Collections.emptySet(), false);
    private static final List<VectorSearchHit> HITS      = Collections.singletonList(new VectorSearchHit("g1", 0.9));

    @BeforeClass
    public void shortenRetrySleep() throws Exception {
        ApplicationProperties.get().setProperty(AtlasConfiguration.SEMANTIC_RETRY_SLEEP_MS.getPropertyName(), 1);
    }

    @AfterClass
    public void resetRetrySleep() throws Exception {
        ApplicationProperties.get().clearProperty(AtlasConfiguration.SEMANTIC_RETRY_SLEEP_MS.getPropertyName());
    }

    @Test
    public void searchByTextKeepsTheModelResolvedOnTheFirstSearch() throws Exception {
        try (FakeOpenSearch openSearch = new FakeOpenSearch("old")) {
            assertEquals(openSearch.store.searchByText("q", 5, NO_FILTER), HITS);

            openSearch.deployedModelId = "new";

            SemanticSearchException e = expectThrows(SemanticSearchException.class, () -> openSearch.store.searchByText("q", 5, NO_FILTER));

            assertTrue(e.getMessage().contains("search failed"), e.getMessage());
            assertEquals(openSearch.searchedModelIds, Arrays.asList("old", "old"));
        }
    }

    @Test
    public void isReadyIsFalseWhenAnotherModelReplacedTheOneInUse() throws Exception {
        try (FakeOpenSearch openSearch = new FakeOpenSearch("old")) {
            openSearch.store.searchByText("q", 5, NO_FILTER);
            assertTrue(openSearch.store.isReady());

            openSearch.deployedModelId = "new";
            assertFalse(openSearch.store.isReady());
        }
    }

    @Test
    public void parseStoredEmbedding() {
        String json = "{"
                + "\"hits\": {"
                + "  \"hits\": [{"
                + "    \"_id\": \"doc-abc\","
                + "    \"_source\": {"
                + "      \"" + SEMANTIC_EMBEDDING_FIELD + "\": [0.1, 0.2]"
                + "    }"
                + "  }]"
                + "}"
                + "}";

        assertEquals(OpenSearchSemanticStore.parseStoredEmbedding(json).size(), 2);
    }

    @Test
    public void parseStoredEmbeddingReturnsNullWhenMissing() {
        assertNull(OpenSearchSemanticStore.parseStoredEmbedding("{\"hits\":{\"hits\":[]}}"));
        assertNull(OpenSearchSemanticStore.parseStoredEmbedding("{\"hits\":{\"hits\":[{\"_source\":{}}]}}"));
    }

    @Test
    public void buildUpdateEmbeddingByQueryBodyUsesGuidPhraseAndScript() {
        Map<String, Object> body = OpenSearchSemanticStore.buildUpdateEmbeddingByQueryBody("guid-1",
                List.of(0.1, 0.2));
        assertEquals(AtlasJson.toJson(body.get("query")), "{\"match_phrase\":{\"__guid\":\"guid-1\"}}");
        assertTrue(body.containsKey("script"));

        String serialized = AtlasJson.toJson(body);
        assertTrue(serialized.contains(SEMANTIC_EMBEDDING_FIELD));
        assertTrue(serialized.contains("params.embedding"));
    }

    @Test
    public void parseUpdateByQueryUpdatedCount() {
        assertEquals(OpenSearchSemanticStore.parseUpdateByQueryUpdatedCount("{\"updated\":1}"), 1);
        assertEquals(OpenSearchSemanticStore.parseUpdateByQueryUpdatedCount("{\"updated\":0}"), 0);
        assertEquals(OpenSearchSemanticStore.parseUpdateByQueryUpdatedCount("{}"), -1);
    }

    @Test
    public void parseUpdateByQueryVersionConflicts() {
        assertEquals(OpenSearchSemanticStore.parseUpdateByQueryVersionConflicts("{\"version_conflicts\":1}"), 1);
        assertEquals(OpenSearchSemanticStore.parseUpdateByQueryVersionConflicts("{\"updated\":0}"), 0);
        assertEquals(OpenSearchSemanticStore.parseUpdateByQueryVersionConflicts("{}"), 0);
    }

    @Test
    public void entityScanBodyPagesInPointInTimeAfterLastSortValue() {
        String missing = AtlasJson.toJson(OpenSearchSemanticStore.buildEntityScanBody(true, 50, "pit-1", Collections.singletonList(42)));
        assertTrue(missing.contains("\"exists\":{\"field\":\"" + SEMANTIC_EMBEDDING_FIELD + "\"}"));
        assertTrue(missing.contains("\"sort\":[{\"_shard_doc\":\"asc\"}]"));
        assertEquals(OpenSearchSemanticStore.buildEntityScanBody(true, 50, "pit-1", null).get("pit"), Map.of("id", "pit-1", "keep_alive", "10m"));
        assertTrue(missing.contains("\"search_after\":[42]"));
        assertTrue(missing.contains("\"size\":50"));

        String all = AtlasJson.toJson(OpenSearchSemanticStore.buildEntityScanBody(false, 50, "pit-1", null));
        assertFalse(all.contains(SEMANTIC_EMBEDDING_FIELD));
        assertFalse(all.contains("search_after"));
    }

    @Test
    public void vectorFilterCombinesTypesStateAndExcludedGuids() {
        String json = AtlasJson.toJson(OpenSearchSemanticStore.buildVectorFilter(
                new VectorSearchFilter(Collections.singleton("hive_table"), Collections.singleton("guid-1"), true)));

        assertTrue(json.contains("\"filter\":[{\"terms\":{\"__typeName.keyword\":[\"hive_table\"]}},{\"term\":{\"__state.keyword\":\"ACTIVE\"}}]"));
        assertTrue(json.contains("\"must_not\":[{\"match_phrase\":{\"__guid\":\"guid-1\"}}]"));
        assertNull(OpenSearchSemanticStore.buildVectorFilter(new VectorSearchFilter(Collections.emptySet(), Collections.emptySet(), false)));
    }

    @Test
    public void vectorFilterAddsTheEntityFilterClause() {
        Map<String, Object> entityFilterClause = Collections.singletonMap("term", Collections.singletonMap("Asset•__s_owner", "alice"));

        String json = AtlasJson.toJson(OpenSearchSemanticStore.buildVectorFilter(
                new VectorSearchFilter(Collections.emptySet(), Collections.emptySet(), false, entityFilterClause)));

        assertEquals(json, "{\"bool\":{\"filter\":[{\"term\":{\"Asset•__s_owner\":\"alice\"}}]}}");
    }

    @Test
    public void parseSearchHitsReadsGuidFromSourceAndScore() {
        String json = "{\"hits\":{\"hits\":["
                + "{\"_id\":\"doc-1\",\"_score\":0.91,\"_source\":{\"__guid\":\"g1\"}},"
                + "{\"_id\":\"doc-2\",\"_source\":{\"__guid\":\"g2\"}},"
                + "{\"_id\":\"doc-3\",\"_score\":0.5,\"_source\":{}}"
                + "]}}";

        List<VectorSearchHit> hits = OpenSearchSemanticStore.parseSearchHits(json);

        assertEquals(hits, Arrays.asList(new VectorSearchHit("g1", 0.91), new VectorSearchHit("g2", 0.0)));
    }

    @Test
    public void parseSearchHitsReturnsEmptyWithoutHits() {
        assertTrue(OpenSearchSemanticStore.parseSearchHits("{}").isEmpty());
        assertTrue(OpenSearchSemanticStore.parseSearchHits("{\"hits\":{\"total\":{\"value\":0}}}").isEmpty());
    }

    @Test
    public void parseEntityScanPageReturnsGuidsLastSortAndPitId() throws Exception {
        String json = "{\"pit_id\":\"pit-2\",\"_shards\":{\"total\":3,\"failed\":0},\"hits\":{\"hits\":["
                + "{\"_id\":\"a\",\"_source\":{\"__guid\":\"g1\"},\"sort\":[7]},"
                + "{\"_id\":\"b\",\"_source\":{\"__guid\":\"g2\"},\"sort\":[9]}"
                + "]}}";

        OpenSearchSemanticStore.EntityScanPage page = OpenSearchSemanticStore.parseEntityScanPage(json);
        assertEquals(page.guids, Arrays.asList("g1", "g2"));
        assertEquals(page.hitCount, 2);
        assertEquals(page.lastSort, Collections.singletonList(9));
        assertEquals(page.pitId, "pit-2");

        OpenSearchSemanticStore.EntityScanPage empty = OpenSearchSemanticStore.parseEntityScanPage("{\"hits\":{\"hits\":[]}}");
        assertTrue(empty.guids.isEmpty());
        assertEquals(empty.hitCount, 0);
    }

    @Test
    public void parseEntityScanPageFailsRetryablyOnShardFailure() {
        try {
            OpenSearchSemanticStore.parseEntityScanPage("{\"_shards\":{\"total\":3,\"failed\":1},\"hits\":{\"hits\":[]}}");
            fail("expected SemanticSearchException");
        } catch (SemanticSearchException e) {
            assertTrue(e.isRetryable());
        }
    }

    @Test
    public void parseEntityScanPageFailsRetryablyWhenTheSearchTimedOut() {
        SemanticSearchException e = expectThrows(SemanticSearchException.class,
                () -> OpenSearchSemanticStore.parseEntityScanPage("{\"timed_out\":true,\"_shards\":{\"total\":3,\"failed\":0},\"hits\":{\"hits\":[]}}"));

        assertTrue(e.isRetryable());
    }

    @Test
    public void parseSearchHitsReturnsTheHitsOfAPartialResponse() {
        String json = "{\"timed_out\":true,\"_shards\":{\"total\":3,\"failed\":1},\"hits\":{\"hits\":[{\"_score\":0.8,\"_source\":{\"__guid\":\"g1\"}}]}}";

        assertEquals(OpenSearchSemanticStore.parseSearchHits(json), Collections.singletonList(new VectorSearchHit("g1", 0.8)));
    }

    @Test
    public void initializeLeavesTheIngestPipelineAloneWhenTheIndexRejectsTheModel() throws Exception {
        String dimensionConf = AtlasConfiguration.SEMANTIC_EMBEDDING_DIMENSION.getPropertyName();

        ApplicationProperties.get().setProperty(dimensionConf, 384);
        try (FakeOpenSearch openSearch = new FakeOpenSearch("m")) {
            openSearch.mappedDimension = 768;

            SemanticSearchException e = expectThrows(SemanticSearchException.class, openSearch.store::initialize);

            assertTrue(e.getMessage().contains("dimension is 768"), e.getMessage());
            assertEquals(openSearch.pipelineWrites.get(), 0);

            openSearch.mappedDimension = 384;
            openSearch.store.initialize();

            assertEquals(openSearch.pipelineWrites.get(), 1);
        } finally {
            ApplicationProperties.get().clearProperty(dimensionConf);
        }
    }

    @Test
    public void updateEmbeddingRetriesTheEmbeddingWhileTheCircuitBreakerIsOpen() throws Exception {
        try (FakeOpenSearch openSearch = new FakeOpenSearch("m")) {
            openSearch.breakerOpenSimulations.set(1);

            openSearch.store.updateEmbedding("g1", "orders");

            assertEquals(openSearch.simulateCalls.get(), 2);
            assertEquals(openSearch.updateCalls.get(), 1);
        }
    }

    @Test
    public void updateEmbeddingFailsAsOverloadedWhenTheCircuitBreakerStaysOpen() throws Exception {
        try (FakeOpenSearch openSearch = new FakeOpenSearch("m")) {
            openSearch.breakerOpenSimulations.set(Integer.MAX_VALUE);

            SemanticSearchException e = expectThrows(SemanticSearchException.class, () -> openSearch.store.updateEmbedding("g1", "orders"));

            assertTrue(e.isStoreOverloaded(), e.getMessage());

            assertEquals(openSearch.updateCalls.get(), 0);
        }
    }

    @Test
    public void parseSimulatedEmbeddingReturnsTheVector() throws Exception {
        String response = "{\"docs\":[{\"doc\":{\"_source\":{\"" + SEMANTIC_EMBEDDING_FIELD + "\":[0.1,0.2]}}}]}";

        assertEquals(OpenSearchSemanticStore.parseSimulatedEmbedding(response).toString(), "[0.1, 0.2]");
    }

    @Test
    public void parseSimulatedEmbeddingMarksResourceErrorsAsOverloaded() {
        for (String type : new String[] {"circuit_breaking_exception", "es_rejected_execution_exception"}) {
            SemanticSearchException e = expectThrows(SemanticSearchException.class,
                    () -> OpenSearchSemanticStore.parseSimulatedEmbedding(simulateError(type, "Memory Circuit Breaker is open")));

            assertTrue(e.isStoreOverloaded(), type);
            assertTrue(e.isRetryable(), type);
            assertTrue(e.getMessage().contains("Memory Circuit Breaker is open"), e.getMessage());
        }
    }

    @Test
    public void parseSimulatedEmbeddingFailsOtherErrorsWithoutRetry() {
        SemanticSearchException e = expectThrows(SemanticSearchException.class,
                () -> OpenSearchSemanticStore.parseSimulatedEmbedding(simulateError("illegal_argument_exception", "bad input")));

        assertFalse(e.isStoreOverloaded());
        assertFalse(e.isRetryable());
    }

    @Test
    public void parsePitId() throws Exception {
        assertEquals(OpenSearchSemanticStore.parsePitId("{\"pit_id\":\"p1\",\"creation_time\":1}"), "p1");
        try {
            OpenSearchSemanticStore.parsePitId("{}");
            fail("expected SemanticSearchException");
        } catch (SemanticSearchException expected) {
        }
    }

    private static String simulateError(String type, String reason) {
        return "{\"docs\":[{\"error\":{\"type\":\"" + type + "\",\"reason\":\"" + reason + "\"}}]}";
    }

    /**
     * Serves the requests of the search path. A search with a model other than the deployed one fails, like
     * OpenSearch does for an undeployed model.
     */
    private static final class FakeOpenSearch implements AutoCloseable {
        final List<String>            searchedModelIds       = new CopyOnWriteArrayList<>();
        final AtomicInteger           breakerOpenSimulations = new AtomicInteger();
        final AtomicInteger           simulateCalls          = new AtomicInteger();
        final AtomicInteger           updateCalls            = new AtomicInteger();
        final AtomicInteger           pipelineWrites         = new AtomicInteger();
        final OpenSearchSemanticStore store;
        volatile String               deployedModelId;
        volatile int                  mappedDimension        = 384;

        private final HttpServer server;
        private final String     indexName = OpenSearchSemanticStore.getVertexIndexName();

        FakeOpenSearch(String deployedModelId) throws IOException {
            this.deployedModelId = deployedModelId;
            this.server          = HttpServer.create(new InetSocketAddress("localhost", 0), 0);

            server.createContext("/", this::handle);
            server.start();

            HttpHost host = new HttpHost("localhost", server.getAddress().getPort());
            store = new OpenSearchSemanticStore(new SemanticHttpClient(Collections.singletonList(host), RequestConfig.DEFAULT, Collections.emptyList(), null));
        }

        @Override
        public void close() {
            store.shutdown();
            server.stop(0);
        }

        @SuppressWarnings("unchecked")
        private void handle(HttpExchange exchange) throws IOException {
            String path   = exchange.getRequestURI().getPath();
            int    status = 200;
            String response;

            if (path.equals("/")) {
                response = "{\"version\":{\"distribution\":\"opensearch\"}}";
            } else if (path.equals("/" + indexName) && exchange.getRequestMethod().equals("HEAD")) {
                response = "";
            } else if (path.equals("/_ingest/pipeline/" + OpenSearchSemanticStore.SEMANTIC_INGEST_PIPELINE_NAME)) {
                pipelineWrites.incrementAndGet();
                response = "{\"acknowledged\":true}";
            } else if (path.equals("/_cluster/health")) {
                response = "{}";
            } else if (path.equals("/_ingest/pipeline/" + OpenSearchSemanticStore.SEMANTIC_INGEST_PIPELINE_NAME + "/_simulate")) {
                simulateCalls.incrementAndGet();
                response = breakerOpenSimulations.getAndDecrement() > 0
                        ? simulateError("circuit_breaking_exception", "Memory Circuit Breaker is open")
                        : "{\"docs\":[{\"doc\":{\"_source\":{\"" + SEMANTIC_EMBEDDING_FIELD + "\":[0.1,0.2]}}}]}";
            } else if (path.equals("/" + indexName + "/_update_by_query")) {
                updateCalls.incrementAndGet();
                response = "{\"updated\":1,\"version_conflicts\":0}";
            } else if (path.equals("/_plugins/_ml/models/_search")) {
                response = "{\"hits\":{\"hits\":[{\"_id\":\"" + deployedModelId + "\",\"_source\":{\"model_config\":{\"embedding_dimension\":"
                        + AtlasConfiguration.SEMANTIC_EMBEDDING_DIMENSION.getInt() + "}}}]}}";
            } else if (path.equals("/" + indexName + "/_settings/index.knn")) {
                response = "{\"" + indexName + "\":{\"settings\":{\"index\":{\"knn\":\"true\"}}}}";
            } else if (path.equals("/" + indexName + "/_mapping")) {
                response = "{\"" + indexName + "\":{\"mappings\":{\"properties\":{\"" + SEMANTIC_EMBEDDING_FIELD + "\":{\"type\":\"knn_vector\",\"dimension\":" + mappedDimension + "}}}}}";
            } else if (path.equals("/" + indexName + "/_search")) {
                Map<String, Object> body    = AtlasJson.fromJson(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8), Map.class);
                Map<String, Object> neural  = (Map<String, Object>) ((Map<String, Object>) body.get("query")).get("neural");
                String              modelId = (String) ((Map<String, Object>) neural.get(SEMANTIC_EMBEDDING_FIELD)).get("model_id");

                searchedModelIds.add(modelId);

                if (!modelId.equals(deployedModelId)) {
                    status   = 400;
                    response = "{\"error\":\"search failed\"}";
                } else {
                    response = "{\"hits\":{\"hits\":[{\"_score\":0.9,\"_source\":{\"__guid\":\"g1\"}}]}}";
                }
            } else {
                status   = 404;
                response = "{}";
            }

            byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }
}
