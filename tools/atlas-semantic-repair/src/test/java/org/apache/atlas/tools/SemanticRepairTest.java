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

import org.apache.atlas.repository.graphdb.AtlasGraph;
import org.apache.atlas.semantic.SemanticEntityEmbedder;
import org.apache.atlas.semantic.SemanticEntityEmbedder.IndexStats;
import org.testng.annotations.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class SemanticRepairTest {
    @Test
    public void dryRunCountsCandidatesWithoutEmbedding() {
        SemanticEntityEmbedder embedder = mock(SemanticEntityEmbedder.class);
        AtlasGraph             graph    = mock(AtlasGraph.class);
        SemanticRepair         repair   = new SemanticRepair(embedder, graph, true);

        repair.repairPage(Arrays.asList("g1", "g2"));
        repair.repairPage(Collections.singletonList("g3"));

        assertEquals(repair.matched, 3);
        assertEquals(repair.stats.getIndexed(), 0);
        verifyNoInteractions(embedder, graph);
    }

    @Test
    public void repairPageAddsUpStatsAndRollsBackEachPage() {
        SemanticEntityEmbedder embedder = mock(SemanticEntityEmbedder.class);
        AtlasGraph             graph    = mock(AtlasGraph.class);
        SemanticRepair         repair   = new SemanticRepair(embedder, graph, false);
        when(embedder.embed(any())).thenReturn(new IndexStats(1, 1, 0), new IndexStats(0, 0, 1));

        repair.repairPage(Arrays.asList("g1", "g2"));
        repair.repairPage(Collections.singletonList("g3"));

        assertEquals(repair.matched, 3);
        assertEquals(repair.stats.getIndexed(), 1);
        assertEquals(repair.stats.getSkipped(), 1);
        assertEquals(repair.stats.getFailed(), 1);
        verify(graph, times(2)).rollback();
    }

    @Test
    public void repairPagePausesBetweenPagesOnly() {
        SemanticEntityEmbedder embedder = mock(SemanticEntityEmbedder.class);
        SemanticRepair         repair   = new SemanticRepair(embedder, mock(AtlasGraph.class), false, 200);
        when(embedder.embed(any())).thenReturn(new IndexStats(1, 0, 0));

        long start = System.nanoTime();
        repair.repairPage(Collections.singletonList("g1"));
        long firstPageMs = (System.nanoTime() - start) / 1_000_000;

        start = System.nanoTime();
        repair.repairPage(Collections.singletonList("g2"));
        long secondPageMs = (System.nanoTime() - start) / 1_000_000;

        assertTrue(firstPageMs < 200, "first page waited " + firstPageMs + " ms");
        assertTrue(secondPageMs >= 200, "second page waited " + secondPageMs + " ms");
        assertEquals(repair.stats.getIndexed(), 2);
    }

    @Test
    public void dryRunDoesNotPause() {
        SemanticRepair repair = new SemanticRepair(mock(SemanticEntityEmbedder.class), mock(AtlasGraph.class), true, 60_000);

        repair.repairPage(Collections.singletonList("g1"));
        repair.repairPage(Collections.singletonList("g2"));

        assertEquals(repair.matched, 2);
    }

    @Test
    public void repairPageRetriesThePageWhileTheStoreIsOverloaded() {
        SemanticEntityEmbedder embedder = mock(SemanticEntityEmbedder.class);
        AtlasGraph             graph    = mock(AtlasGraph.class);
        SemanticRepair         repair   = new SemanticRepair(embedder, graph, false, 1, 60_000);
        when(embedder.embed(any())).thenReturn(new IndexStats(1, 0, 1, true), new IndexStats(1, 0, 1, true), new IndexStats(3, 0, 0));

        repair.repairPage(Arrays.asList("g1", "g2", "g3"));

        assertEquals(repair.matched, 3);
        assertEquals(repair.stats.getIndexed(), 3);
        assertEquals(repair.stats.getFailed(), 0);
        verify(embedder, times(3)).embed(any());
        verify(graph, times(3)).rollback();
    }

    @Test
    public void repairPageStopsWhenTheStoreStaysOverloaded() {
        SemanticEntityEmbedder embedder = mock(SemanticEntityEmbedder.class);
        AtlasGraph             graph    = mock(AtlasGraph.class);
        SemanticRepair         repair   = new SemanticRepair(embedder, graph, false, 1, 50);
        when(embedder.embed(any())).thenReturn(new IndexStats(1, 0, 1, true));

        expectThrows(IllegalStateException.class, () -> repair.repairPage(Arrays.asList("g1", "g2", "g3")));

        assertEquals(repair.stats.getIndexed(), 1);
        assertEquals(repair.stats.getFailed(), 1);
        verify(embedder, atLeast(2)).embed(any());
    }

    @Test
    public void repairPageReportsAnInterruptDuringTheOverloadWait() {
        SemanticEntityEmbedder embedder = mock(SemanticEntityEmbedder.class);
        SemanticRepair         repair   = new SemanticRepair(embedder, mock(AtlasGraph.class), false, 60_000, 300_000);
        when(embedder.embed(any())).thenReturn(new IndexStats(1, 0, 1, true));

        Thread.currentThread().interrupt();
        try {
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> repair.repairPage(Arrays.asList("g1", "g2")));

            assertEquals(e.getMessage(), "Semantic repair interrupted");
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void repairPageRollsBackWhenEmbeddingThrows() {
        SemanticEntityEmbedder embedder = mock(SemanticEntityEmbedder.class);
        AtlasGraph             graph    = mock(AtlasGraph.class);
        SemanticRepair         repair   = new SemanticRepair(embedder, graph, false);
        when(embedder.embed(any())).thenThrow(new IllegalStateException("graph closed"));

        expectThrows(IllegalStateException.class, () -> repair.repairPage(Collections.singletonList("g1")));

        verify(graph).rollback();
    }
}
