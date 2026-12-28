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
package org.apache.atlas.semantic.indexer;

import org.apache.atlas.ApplicationProperties;
import org.apache.atlas.AtlasConfiguration;
import org.apache.atlas.kafka.AtlasKafkaMessage;
import org.apache.atlas.kafka.KafkaNotification;
import org.apache.atlas.model.notification.EntityNotification;
import org.apache.atlas.model.notification.EntityNotification.EntityNotificationV2;
import org.apache.atlas.notification.NotificationConsumer;
import org.apache.atlas.notification.NotificationInterface.NotificationType;
import org.apache.atlas.repository.graph.AtlasGraphProvider;
import org.apache.atlas.repository.graphdb.janus.AtlasJanusGraphDatabase;
import org.apache.atlas.repository.store.graph.v2.AtlasGraphUtilsV2;
import org.apache.atlas.semantic.OpenSearchSemanticStore;
import org.apache.atlas.semantic.SemanticEntityEmbedder;
import org.apache.atlas.semantic.SemanticEntityEmbedder.IndexStats;
import org.apache.atlas.semantic.SemanticIndexSetup;
import org.apache.atlas.semantic.SemanticSearchException;
import org.apache.atlas.semantic.SemanticTextBuilder;
import org.apache.atlas.semantic.SemanticVectorStore;
import org.apache.atlas.utils.SSLUtil;
import org.apache.commons.configuration2.Configuration;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Standalone Kafka consumer that enriches entity metadata and writes semantic embeddings
 * to the JanusGraph OpenSearch vertex index.
 */
public class SemanticIndexer {
    private static final Logger LOG = LoggerFactory.getLogger(SemanticIndexer.class);

    private static final long SHUTDOWN_TIMEOUT_MS   = 30_000L;
    private static final long BACKEND_RETRY_WAIT_MS = 10_000L;
    private static final int  BACKEND_WAIT_MAX_ATTEMPTS = 30;
    private static final String GRAPH_PROBE_GUID    = "00000000-0000-0000-0000-000000000000";

    private static volatile boolean                                  running = true;
    private static volatile NotificationConsumer<EntityNotification> consumer;

    private SemanticIndexer() {
    }

    public static void main(String[] args) {
        int exitCode = 1;
        SemanticIndexerHealthServer healthServer = null;
        KafkaNotification kafkaNotification = null;
        final CountDownLatch stopped = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Semantic Indexer shutdown requested; stopping after the current batch (up to {} ms)", SHUTDOWN_TIMEOUT_MS);
            running = false;
            NotificationConsumer<EntityNotification> current = consumer;
            if (current != null) {
                current.wakeup();
            }
            try {
                stopped.await(SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "semantic-indexer-shutdown"));

        try {
            SSLUtil sslUtil = new SSLUtil();
            sslUtil.setSSLContext();

            SemanticIndexSetup.validateConfiguration(); // before opening the graph, which may create the vertex index
            SemanticEntityEmbedder.disableGraphDbCache();

            Configuration config = ApplicationProperties.get();
            config.setProperty("atlas.kafka.entities.group.id", AtlasConfiguration.SEMANTIC_INDEXER_KAFKA_GROUP_ID.getString());
            config.setProperty("atlas.kafka.poll.timeout.ms",
                    AtlasConfiguration.SEMANTIC_INDEXER_KAFKA_POLL_TIMEOUT_MS.getLong());
            // a glossary-term update fans out to every assigned entity; allow long batches without a rebalance
            config.setProperty("atlas.kafka.max.poll.interval.ms",
                    AtlasConfiguration.SEMANTIC_INDEXER_KAFKA_MAX_POLL_INTERVAL_MS.getInt());
            // Atlas defaults to 1 record per poll; a larger poll lets processMessages dedup guids across messages
            config.setProperty("atlas.kafka.max.poll.records",
                    AtlasConfiguration.SEMANTIC_INDEXER_KAFKA_MAX_POLL_RECORDS.getInt());

            SemanticVectorStore semanticStore = new OpenSearchSemanticStore();
            if (!waitForBackends(semanticStore)) {
                exitCode = 0;
                return;
            }

            SemanticEntityEmbedder embedder = new SemanticEntityEmbedder(new SemanticTextBuilder(), semanticStore);

            kafkaNotification = new KafkaNotification(config);
            consumer = singleConsumer(kafkaNotification.<EntityNotification>createConsumers(NotificationType.ENTITIES, 1, false));

            Set<String> subscription = consumer.subscription();
            if (subscription == null || subscription.isEmpty()) {
                throw new IllegalStateException("Kafka consumer could not be created or subscribed; check atlas.kafka.bootstrap.servers");
            }

            // only once the backends are ready and the consumer is subscribed: /health then means "consuming"
            if (AtlasConfiguration.SEMANTIC_INDEXER_HEALTH_ENABLED.getBoolean()) {
                healthServer = new SemanticIndexerHealthServer(
                        AtlasConfiguration.SEMANTIC_INDEXER_HEALTH_PORT.getInt(),
                        AtlasConfiguration.SEMANTIC_INDEXER_HEALTH_PATH.getString());
                healthServer.start();
            }

            LOG.info("Semantic Indexer started (groupId={}, pollTimeoutMs={}, maxPollRecords={})",
                    AtlasConfiguration.SEMANTIC_INDEXER_KAFKA_GROUP_ID.getString(),
                    AtlasConfiguration.SEMANTIC_INDEXER_KAFKA_POLL_TIMEOUT_MS.getLong(),
                    AtlasConfiguration.SEMANTIC_INDEXER_KAFKA_MAX_POLL_RECORDS.getInt());

            while (running) {
                List<AtlasKafkaMessage<EntityNotification>> messages;
                try {
                    messages = consumer.receive();
                } catch (WakeupException e) {
                    LOG.info("Semantic Indexer poll interrupted during shutdown");
                    break;
                }

                if (messages == null || messages.isEmpty()) {
                    continue;
                }

                boolean commit;
                try {
                    commit = processRetryingWhileBackendsDown(messages, embedder, semanticStore);
                } catch (RuntimeException e) {
                    if (running) {
                        throw e;
                    }
                    // JanusGraph's own shutdown hook runs concurrently with ours and may close the graph mid-batch
                    LOG.info("Semantic Indexer stopped during a batch; its {} Kafka message(s) are not committed and will be redelivered", messages.size());
                    LOG.debug("Batch interrupted by shutdown", e);
                    break;
                }

                if (commit) {
                    commitOffsets(consumer, messages);
                }
            }

            exitCode = 0;
        } catch (Exception e) {
            LOG.error("Semantic Indexer failed", e);
        } finally {
            if (consumer != null) {
                try {
                    consumer.close();
                } catch (Exception e) {
                    LOG.warn("Failed to close Kafka consumer", e);
                }
            }

            if (kafkaNotification != null) {
                try {
                    kafkaNotification.close();
                } catch (Exception e) {
                    LOG.warn("Failed to close Kafka notification", e);
                }
            }

            if (healthServer != null) {
                healthServer.close();
            }

            LOG.info("Semantic Indexer exiting with code {}", exitCode);
            stopped.countDown();

            // System.exit() blocks forever when called while shutdown hooks are running
            if (running) {
                System.exit(exitCode);
            }
        }
    }

    static IndexStats processMessages(List<AtlasKafkaMessage<EntityNotification>> messages,
                                      SemanticEntityEmbedder embedder) {
        Set<String> guids          = new LinkedHashSet<>();
        int         expandFailures = 0;

        try {
            for (AtlasKafkaMessage<EntityNotification> kafkaMessage : messages) {
                EntityNotification notification = kafkaMessage.getMessage();
                if (!(notification instanceof EntityNotificationV2)) {
                    continue;
                }

                EntityNotificationV2 entityNotification = (EntityNotificationV2) notification;
                if (!SemanticNotificationFilter.shouldProcess(entityNotification)) {
                    continue;
                }

                // per message, so one unreadable message doesn't drop the rest of the poll
                try {
                    guids.addAll(SemanticNotificationGuidExpander.expandForIndexing(
                            SemanticNotificationFilter.extractGuidTypes(entityNotification)));
                } catch (RuntimeException e) {
                    expandFailures++;
                    LOG.error("Failed to expand guids of Kafka message at offset {} ({})",
                            kafkaMessage.getOffset(), kafkaMessage.getTopicPartition(), e);
                }
            }

            IndexStats stats = new IndexStats(0, 0, expandFailures);
            if (!guids.isEmpty()) {
                LOG.info("Processing {} guid(s) from {} Kafka message(s)", guids.size(), messages.size());
                stats = stats.add(embedder.embed(guids));
            }
            return stats;
        } finally {
            // end the thread-bound read tx so the next message never reads vertices cached before its commit
            SemanticEntityEmbedder.endGraphRead(AtlasGraphProvider.getGraphInstance());
        }
    }

    /**
     * Processes the poll, and again every BACKEND_RETRY_WAIT_MS while it isn't committable (see isCommittable).
     * Returns whether to commit: false on shutdown. Throws after BACKEND_WAIT_MAX_ATTEMPTS waits.
     */
    private static boolean processRetryingWhileBackendsDown(List<AtlasKafkaMessage<EntityNotification>> messages,
                                                            SemanticEntityEmbedder embedder,
                                                            SemanticVectorStore semanticStore) throws InterruptedException {
        boolean ready = true;

        for (int attempt = 1; ; attempt++) {
            if (ready && isCommittable(processMessages(messages, embedder), () -> backendsReady(semanticStore))) {
                return true;
            }
            if (!running) {
                LOG.info("Semantic Indexer stopped during a batch; its {} Kafka message(s) are not committed and will be redelivered", messages.size());
                return false;
            }
            if (attempt > BACKEND_WAIT_MAX_ATTEMPTS) {
                throw new IllegalStateException("OpenSearch, the embedding model or the graph is still unavailable or overloaded after "
                        + BACKEND_WAIT_MAX_ATTEMPTS + " attempts; exiting without committing the poll");
            }
            LOG.warn("OpenSearch, the embedding model or the graph is unavailable or overloaded (attempt {}/{}): retrying {} Kafka message(s) (first offset={}) in {} ms",
                    attempt, BACKEND_WAIT_MAX_ATTEMPTS, messages.size(), messages.get(0).getOffset(), BACKEND_RETRY_WAIT_MS);
            Thread.sleep(BACKEND_RETRY_WAIT_MS);
            if (!running) {
                return false;
            }
            ready = backendsReady(semanticStore);
        }
    }

    /**
     * A poll is committed when it has no failures, or only failures specific to the entities (e.g. HTTP 400), which
     * atlas_semantic_repair.sh backfills: the vector store didn't refuse work for lack of resources (e.g. an open ML
     * circuit breaker, while the model is still deployed) and the backends answer.
     */
    static boolean isCommittable(IndexStats stats, BooleanSupplier backendsReady) {
        return !stats.hasFailures() || (!stats.isStoreOverloaded() && backendsReady.getAsBoolean());
    }

    /**
     * Opens the graph and sets up the vector store, waiting while a backend is down or Atlas hasn't created the
     * vertex index yet. Returns false when shutdown is requested while waiting; a configuration error is thrown.
     */
    private static boolean waitForBackends(SemanticVectorStore semanticStore) throws InterruptedException, SemanticSearchException {
        for (int attempt = 1; running; attempt++) {
            try {
                AtlasJanusGraphDatabase.getGraphInstance();
                semanticStore.initialize();
                return true;
            } catch (SemanticSearchException e) {
                if (!e.isRetryable() || attempt == BACKEND_WAIT_MAX_ATTEMPTS) {
                    throw e;
                }
                LOG.warn("OpenSearch is not ready (attempt {}/{}), retrying in {} ms: {}", attempt, BACKEND_WAIT_MAX_ATTEMPTS, BACKEND_RETRY_WAIT_MS, e.getMessage());
            } catch (RuntimeException e) {
                if (attempt == BACKEND_WAIT_MAX_ATTEMPTS) {
                    throw e;
                }
                LOG.warn("The graph is not available (attempt {}/{}), retrying in {} ms: {}", attempt, BACKEND_WAIT_MAX_ATTEMPTS, BACKEND_RETRY_WAIT_MS, e.getMessage());
            }
            Thread.sleep(BACKEND_RETRY_WAIT_MS);
        }
        return false;
    }

    /**
     * Whether the graph storage backend and the vector store both answer. Atlas has no graph health API: any read
     * that reaches the storage backend tells whether it answers.
     */
    private static boolean backendsReady(SemanticVectorStore semanticStore) {
        try {
            AtlasGraphUtilsV2.findByGuid(GRAPH_PROBE_GUID);
            SemanticEntityEmbedder.endGraphRead(AtlasGraphProvider.getGraphInstance());
            return semanticStore.isReady();
        } catch (RuntimeException e) {
            return false;
        }
    }

    /**
     * createConsumers() creates one consumer per topic in atlas.notification.entities.consumer.topic.names, whatever
     * count is requested; the indexer polls and commits a single consumer, so the topics of the others would be
     * silently skipped. Those are closed and startup fails instead.
     */
    static <T> NotificationConsumer<T> singleConsumer(List<NotificationConsumer<T>> consumers) {
        if (consumers == null || consumers.isEmpty()) {
            throw new IllegalStateException("Kafka consumer could not be created; check atlas.kafka.bootstrap.servers");
        }

        if (consumers.size() > 1) {
            for (NotificationConsumer<T> consumer : consumers) {
                try {
                    consumer.close();
                } catch (RuntimeException e) {
                    LOG.warn("Failed to close Kafka consumer", e);
                }
            }

            throw new IllegalStateException("The Semantic Indexer consumes a single entity notification topic, but "
                    + AtlasConfiguration.NOTIFICATION_ENTITIES_CONSUMER_TOPIC_NAMES.getPropertyName() + " lists " + consumers.size()
                    + ": set it to the topic Atlas publishes to (" + AtlasConfiguration.NOTIFICATION_ENTITIES_TOPIC_NAME.getPropertyName() + ")");
        }

        return consumers.get(0);
    }

    static void commitOffsets(NotificationConsumer<EntityNotification> consumer,
                              List<AtlasKafkaMessage<EntityNotification>> messages) {
        Map<TopicPartition, Long> nextOffsets = new HashMap<>();
        for (AtlasKafkaMessage<EntityNotification> kafkaMessage : messages) {
            nextOffsets.merge(kafkaMessage.getTopicPartition(), kafkaMessage.getOffset() + 1, Math::max);
        }

        for (Map.Entry<TopicPartition, Long> entry : nextOffsets.entrySet()) {
            for (int attempt = 1; ; attempt++) {
                try {
                    consumer.commit(entry.getKey(), entry.getValue());
                    break;
                } catch (WakeupException e) {
                    // shutdown hook called wakeup() while we were indexing; the flag is cleared once thrown, so retry
                    if (attempt < 2) {
                        continue;
                    }
                    LOG.warn("Failed to commit offset {} for {} during shutdown; batch may be redelivered", entry.getValue(), entry.getKey(), e);
                    break;
                } catch (KafkaException e) {
                    // e.g. CommitFailedException after a rebalance: the batch is redelivered (re-indexing is idempotent)
                    LOG.warn("Failed to commit offset {} for {}; batch may be redelivered", entry.getValue(), entry.getKey(), e);
                    break;
                }
            }
        }
    }
}
