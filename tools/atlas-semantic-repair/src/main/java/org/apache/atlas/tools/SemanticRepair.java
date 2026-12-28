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
package org.apache.atlas.tools;

import org.apache.atlas.repository.graph.AtlasGraphProvider;
import org.apache.atlas.repository.graphdb.AtlasGraph;
import org.apache.atlas.repository.graphdb.janus.AtlasJanusGraphDatabase;
import org.apache.atlas.semantic.OpenSearchSemanticStore;
import org.apache.atlas.semantic.SemanticEntityEmbedder;
import org.apache.atlas.semantic.SemanticEntityEmbedder.IndexStats;
import org.apache.atlas.semantic.SemanticIndexSetup;
import org.apache.atlas.semantic.SemanticTextBuilder;
import org.apache.atlas.semantic.SemanticVectorStore;
import org.apache.atlas.utils.SSLUtil;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.Options;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;

/**
 * Backfills semantic embeddings. Candidates come from the JanusGraph vertex index in OpenSearch (no graph scan):
 * by default only active entities without an embedding (e.g. after a reindex wiped them); with {@code --all} every
 * active entity (e.g. after a model change); with {@code --guid} a single entity. Entity text is always built
 * from the graph, which also re-checks state and type.
 */
public class SemanticRepair {
    private static final Logger LOG = LoggerFactory.getLogger(SemanticRepair.class);

    private static final int EXIT_CODE_SUCCESS = 0;
    private static final int EXIT_CODE_FAILED  = 1;
    private static final int DEFAULT_PAGE_SIZE = 50;

    // a page's processing, overload wait and pause must stay well under the 10 min its OpenSearch point in time is kept
    private static final long OVERLOAD_RETRY_WAIT_MS = 10_000L;
    private static final long OVERLOAD_MAX_WAIT_MS   = 5 * 60_000L;
    private static final long DEFAULT_PAUSE_MS       = 1_000L;
    private static final long MAX_PAUSE_MS           = 60_000L;

    private final SemanticEntityEmbedder embedder;
    private final AtlasGraph             graph;
    private final boolean                dryRun;
    private final long                   pauseMs;
    private final long                   overloadRetryWaitMs;
    private final long                   overloadMaxWaitMs;

    long       matched;
    IndexStats stats = new IndexStats(0, 0, 0);
    private int pages;

    SemanticRepair(SemanticEntityEmbedder embedder, AtlasGraph graph, boolean dryRun) {
        this(embedder, graph, dryRun, 0);
    }

    SemanticRepair(SemanticEntityEmbedder embedder, AtlasGraph graph, boolean dryRun, long pauseMs) {
        this(embedder, graph, dryRun, pauseMs, OVERLOAD_RETRY_WAIT_MS, OVERLOAD_MAX_WAIT_MS);
    }

    SemanticRepair(SemanticEntityEmbedder embedder, AtlasGraph graph, boolean dryRun, long overloadRetryWaitMs, long overloadMaxWaitMs) {
        this(embedder, graph, dryRun, 0, overloadRetryWaitMs, overloadMaxWaitMs);
    }

    private SemanticRepair(SemanticEntityEmbedder embedder, AtlasGraph graph, boolean dryRun, long pauseMs, long overloadRetryWaitMs, long overloadMaxWaitMs) {
        this.embedder            = embedder;
        this.graph               = graph;
        this.dryRun              = dryRun;
        this.pauseMs             = pauseMs;
        this.overloadRetryWaitMs = overloadRetryWaitMs;
        this.overloadMaxWaitMs   = overloadMaxWaitMs;
    }

    public static void main(String[] args) {
        int exitCode = EXIT_CODE_FAILED;

        try {
            CommandLine cmd       = parseArgs(args);
            int         batchSize = (int) Math.min(parseNumber(cmd, "batch-size", DEFAULT_PAGE_SIZE), Integer.MAX_VALUE);
            boolean     dryRun    = cmd.hasOption("dry-run");
            boolean     all       = cmd.hasOption("all");
            String      guid      = cmd.getOptionValue("guid");
            long        pauseMs   = parseNumber(cmd, "pause-ms", DEFAULT_PAUSE_MS);

            if (batchSize <= 0) {
                throw new IllegalArgumentException("--batch-size must be > 0");
            }

            if (pauseMs < 0 || pauseMs > MAX_PAUSE_MS) {
                throw new IllegalArgumentException("--pause-ms must be between 0 and " + MAX_PAUSE_MS);
            }

            if (all && StringUtils.isNotBlank(guid)) {
                throw new IllegalArgumentException("--all and --guid are mutually exclusive");
            }

            SSLUtil sslUtil = new SSLUtil();
            sslUtil.setSSLContext();

            SemanticIndexSetup.validateConfiguration(); // before opening the graph, which may create the vertex index
            SemanticEntityEmbedder.disableGraphDbCache();
            AtlasJanusGraphDatabase.getGraphInstance();
            AtlasGraph graph = AtlasGraphProvider.getGraphInstance();

            SemanticVectorStore semanticStore = new OpenSearchSemanticStore();
            if (!dryRun) {
                semanticStore.initialize(); // checks knn, creates/updates pipeline and mapping: skip on dry-run
            }

            SemanticEntityEmbedder embedder = new SemanticEntityEmbedder(new SemanticTextBuilder(), semanticStore);
            SemanticRepair         repair   = new SemanticRepair(embedder, graph, dryRun, pauseMs);
            String                 mode     = StringUtils.isNotBlank(guid) ? "guid" : all ? "all" : "missing";

            LOG.info("Semantic repair starting (mode={}, dryRun={}, batchSize={}, pauseMs={})", mode, dryRun, batchSize, pauseMs);

            if (StringUtils.isNotBlank(guid)) {
                repair.repairPage(Collections.singletonList(guid));
            } else {
                semanticStore.scanEntities(!all, batchSize, repair::repairPage);
            }

            LOG.info("Semantic repair completed (mode={}, dryRun={}): matched={}, indexed={}, skipped={}, failed={}",
                    mode, dryRun, repair.matched, repair.stats.getIndexed(), repair.stats.getSkipped(), repair.stats.getFailed());

            exitCode = repair.stats.hasFailures() ? EXIT_CODE_FAILED : EXIT_CODE_SUCCESS;
        } catch (Exception e) {
            LOG.error("Semantic repair failed", e);
        }

        System.exit(exitCode);
    }

    void repairPage(List<String> guids) {
        matched += guids.size();

        if (!dryRun) {
            if (pages++ > 0) {
                pauseBetweenPages();
            }

            stats = stats.add(embedWhileOverloaded(guids));
        }

        LOG.info("Semantic repair progress: matched={}, indexed={}, skipped={}, failed={}",
                matched, stats.getIndexed(), stats.getSkipped(), stats.getFailed());

        if (stats.isStoreOverloaded()) {
            throw new IllegalStateException("OpenSearch still refuses embeddings for lack of resources (e.g. an open ML circuit breaker) after "
                    + overloadMaxWaitMs / 1000 + "s; stopping, rerun repair once it has recovered");
        }
    }

    private void pauseBetweenPages() {
        if (pauseMs > 0) {
            try {
                Thread.sleep(pauseMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();

                throw new IllegalStateException("Semantic repair interrupted", e);
            }
        }
    }

    /**
     * Embeds the page, and while OpenSearch refuses it for lack of resources embeds the whole page again every
     * overloadRetryWaitMs, for at most overloadMaxWaitMs. Returns the stats of the last attempt only, so retried
     * entities aren't counted twice; they are still overloaded if OpenSearch didn't recover in time.
     */
    private IndexStats embedWhileOverloaded(List<String> guids) {
        long deadline = System.currentTimeMillis() + overloadMaxWaitMs;

        for (int attempt = 1; ; attempt++) {
            IndexStats pageStats;

            try {
                pageStats = embedder.embed(guids);
            } finally {
                SemanticEntityEmbedder.endGraphRead(graph); // so cached vertices don't pile up across pages
            }

            if (!pageStats.isStoreOverloaded() || System.currentTimeMillis() + overloadRetryWaitMs > deadline) {
                return pageStats;
            }

            LOG.warn("OpenSearch refuses embeddings for lack of resources (e.g. an open ML circuit breaker); retrying the page of {} entities in {}s (attempt {})",
                    guids.size(), overloadRetryWaitMs / 1000, attempt);

            try {
                Thread.sleep(overloadRetryWaitMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();

                throw new IllegalStateException("Semantic repair interrupted", e);
            }
        }
    }

    private static long parseNumber(CommandLine cmd, String option, long defaultValue) {
        String value = cmd.getOptionValue(option);

        if (value == null) {
            return defaultValue;
        }

        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + option + " must be a number, got '" + value + "'");
        }
    }

    private static CommandLine parseArgs(String[] args) throws Exception {
        Options options = new Options();
        options.addOption(Option.builder().longOpt("batch-size").hasArg().desc("Entities per OpenSearch page (default " + DEFAULT_PAGE_SIZE + ")").build());
        options.addOption(Option.builder().longOpt("dry-run").desc("Count candidate entities without indexing or changing OpenSearch").build());
        options.addOption(Option.builder().longOpt("all").desc("Re-embed every active entity (e.g. after a model change), not only those missing an embedding").build());
        options.addOption(Option.builder().longOpt("guid").hasArg().desc("Repair a single entity guid").build());
        options.addOption(Option.builder().longOpt("pause-ms").hasArg().desc("Pause between pages, to spare a production OpenSearch (default " + DEFAULT_PAUSE_MS + ", 0 for none, max " + MAX_PAUSE_MS + ")").build());
        return new DefaultParser().parse(options, args);
    }
}
