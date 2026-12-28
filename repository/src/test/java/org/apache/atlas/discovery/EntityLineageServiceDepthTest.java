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
package org.apache.atlas.discovery;

import org.apache.atlas.exception.AtlasBaseException;
import org.apache.atlas.model.instance.AtlasEntityHeader;
import org.apache.atlas.model.lineage.AtlasLineageInfo;
import org.apache.atlas.model.lineage.AtlasLineageInfo.LineageDirection;
import org.apache.atlas.model.lineage.AtlasLineageInfo.LineageRelation;
import org.apache.atlas.model.lineage.LineageOnDemandConstraints;
import org.apache.atlas.repository.Constants;
import org.apache.atlas.repository.graphdb.AtlasEdge;
import org.apache.atlas.repository.graphdb.AtlasEdgeDirection;
import org.apache.atlas.repository.graphdb.AtlasGraph;
import org.apache.atlas.repository.graphdb.AtlasVertex;
import org.apache.atlas.type.AtlasTypeRegistry;
import org.apache.atlas.util.AtlasGremlinQueryProvider;
import org.mockito.MockedStatic;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

public class EntityLineageServiceDepthTest {
    private static final String PROCESS_INPUTS_EDGE  = "__Process.inputs";
    private static final String PROCESS_OUTPUTS_EDGE = "__Process.outputs";

    private MockedStatic<AtlasGremlinQueryProvider> gremlinQueryProviderMock;
    private EntityLineageService                    entityLineageService;
    private Map<String, AtlasVertex>                vertices;
    private Map<String, List<AtlasEdge>>            outputsEdges;
    private Map<String, List<AtlasEdge>>            inputsEdges;

    @BeforeMethod
    public void setUp() {
        gremlinQueryProviderMock = mockStatic(AtlasGremlinQueryProvider.class);

        when(AtlasGremlinQueryProvider.getInstance()).thenReturn(mock(AtlasGremlinQueryProvider.class));

        entityLineageService = new EntityLineageService(mock(AtlasTypeRegistry.class), mock(AtlasGraph.class));
        vertices             = new HashMap<>();
        outputsEdges         = new HashMap<>();
        inputsEdges          = new HashMap<>();
    }

    @AfterMethod
    public void tearDown() {
        gremlinQueryProviderMock.close();
    }

    // Root is reached from X by a long path (root <- A <- X) and a short path
    // (root <- X), and X is reached from Z (X <- Y <- Z). With depth 3 the
    // long path is walked first, so X is first visited with only 1 depth
    // left and Z is out of reach on that path. The short path reaches X with
    // 2 depth left, which is enough to reach Z, so Z must be in the result
    // regardless of the order in which the edges are walked.
    @Test
    public void testLineageDepthDiamondLongPathFirst() throws AtlasBaseException {
        buildDiamond();

        AtlasLineageInfo lineageInfo = newLineageInfo("root");

        entityLineageService.traverseEdges(vertices.get("root"), true, 3, lineageInfo);

        assertTrue(hasRelationTo(lineageInfo, "z"), "lineage within depth 3 must include z, relations: " + describe(lineageInfo));
    }

    @Test
    public void testLineageDepthBoundStillHolds() throws AtlasBaseException {
        buildDiamond();

        AtlasLineageInfo lineageInfo = newLineageInfo("root");

        entityLineageService.traverseEdges(vertices.get("root"), true, 2, lineageInfo);

        assertTrue(hasRelationTo(lineageInfo, "y"), "lineage within depth 2 must include y, relations: " + describe(lineageInfo));
        assertFalse(hasRelationTo(lineageInfo, "z"), "lineage within depth 2 must not include z, relations: " + describe(lineageInfo));
    }

    @Test
    public void testLineageOnDemandDepthDiamondLongPathFirst() throws AtlasBaseException {
        buildDiamond();

        AtlasLineageInfo                          lineageInfo    = newLineageInfo("root");
        Map<String, LineageOnDemandConstraints>   constraintsMap = new HashMap<>();

        for (String guid : vertices.keySet()) {
            LineageOnDemandConstraints constraints = new LineageOnDemandConstraints();

            constraints.setDirection(LineageDirection.INPUT);
            constraints.setInputRelationsLimit(100);
            constraints.setOutputRelationsLimit(100);
            constraints.setDepth(3);
            constraintsMap.put(guid, constraints);
        }

        entityLineageService.traverseEdgesOnDemand(vertices.get("root"), true, 3, new HashMap<>(), constraintsMap, lineageInfo);

        assertTrue(hasRelationTo(lineageInfo, "z"), "on-demand lineage within depth 3 must include z, relations: " + describe(lineageInfo));
    }

    @Test
    public void testLineageUnlimitedDepthCycleTerminates() throws AtlasBaseException {
        for (String guid : Arrays.asList("root", "x", "p1", "p2")) {
            vertices.put(guid, newVertex(guid));
            outputsEdges.put(guid, new ArrayList<>());
            inputsEdges.put(guid, new ArrayList<>());
        }

        addProcess("p1", "root", "x");
        addProcess("p2", "x", "root");

        for (Map.Entry<String, AtlasVertex> entry : vertices.entrySet()) {
            when(entry.getValue().getEdges(AtlasEdgeDirection.IN, PROCESS_OUTPUTS_EDGE)).thenReturn(outputsEdges.get(entry.getKey()));
            when(entry.getValue().getEdges(AtlasEdgeDirection.OUT, PROCESS_INPUTS_EDGE)).thenReturn(inputsEdges.get(entry.getKey()));
        }

        AtlasLineageInfo lineageInfo = newLineageInfo("root");

        entityLineageService.traverseEdges(vertices.get("root"), true, -1, lineageInfo);

        assertTrue(hasRelationTo(lineageInfo, "x"), "unlimited lineage must include x, relations: " + describe(lineageInfo));
    }

    private void buildDiamond() {
        for (String guid : Arrays.asList("root", "a", "x", "y", "z", "p1", "p2", "p3", "p4", "p5")) {
            vertices.put(guid, newVertex(guid));
            outputsEdges.put(guid, new ArrayList<>());
            inputsEdges.put(guid, new ArrayList<>());
        }

        // long path first: root <- p1 <- a <- p2 <- x, then short path root <- p5 <- x
        addProcess("p1", "root", "a");
        addProcess("p5", "root", "x");
        addProcess("p2", "a", "x");
        addProcess("p3", "x", "y");
        addProcess("p4", "y", "z");

        for (Map.Entry<String, AtlasVertex> entry : vertices.entrySet()) {
            AtlasVertex vertex = entry.getValue();

            when(vertex.getEdges(AtlasEdgeDirection.IN, PROCESS_OUTPUTS_EDGE)).thenReturn(outputsEdges.get(entry.getKey()));
            when(vertex.getEdges(AtlasEdgeDirection.OUT, PROCESS_INPUTS_EDGE)).thenReturn(inputsEdges.get(entry.getKey()));
        }
    }

    private void addProcess(String processGuid, String outputGuid, String inputGuid) {
        AtlasVertex process = vertices.get(processGuid);
        AtlasVertex output  = vertices.get(outputGuid);
        AtlasVertex input   = vertices.get(inputGuid);

        outputsEdges.get(outputGuid).add(newEdge(processGuid + "-outputs", output, process, PROCESS_OUTPUTS_EDGE));
        inputsEdges.get(processGuid).add(newEdge(processGuid + "-inputs", input, process, PROCESS_INPUTS_EDGE));
    }

    private AtlasVertex newVertex(String guid) {
        AtlasVertex vertex = mock(AtlasVertex.class);

        when(vertex.getIdForDisplay()).thenReturn(guid);
        when(vertex.getProperty(Constants.GUID_PROPERTY_KEY, String.class)).thenReturn(guid);
        when(vertex.getEdges(AtlasEdgeDirection.IN, PROCESS_OUTPUTS_EDGE)).thenReturn(Collections.emptyList());
        when(vertex.getEdges(AtlasEdgeDirection.OUT, PROCESS_INPUTS_EDGE)).thenReturn(Collections.emptyList());

        return vertex;
    }

    private AtlasEdge newEdge(String guid, AtlasVertex inVertex, AtlasVertex outVertex, String label) {
        AtlasEdge edge = mock(AtlasEdge.class);

        when(edge.getInVertex()).thenReturn(inVertex);
        when(edge.getOutVertex()).thenReturn(outVertex);
        when(edge.getLabel()).thenReturn(label);
        when(edge.getProperty(Constants.RELATIONSHIP_GUID_PROPERTY_KEY, String.class)).thenReturn(guid);

        return edge;
    }

    private AtlasLineageInfo newLineageInfo(String baseGuid) {
        Map<String, AtlasEntityHeader> guidEntityMap = new HashMap<>();

        for (String guid : vertices.keySet()) {
            guidEntityMap.put(guid, new AtlasEntityHeader());
        }

        return new AtlasLineageInfo(baseGuid, guidEntityMap, new HashSet<>(), new HashSet<>(), new HashMap<>(), LineageDirection.INPUT, 3);
    }

    private boolean hasRelationTo(AtlasLineageInfo lineageInfo, String guid) {
        for (LineageRelation relation : lineageInfo.getRelations()) {
            if (guid.equals(relation.getFromEntityId()) || guid.equals(relation.getToEntityId())) {
                return true;
            }
        }

        return false;
    }

    private String describe(AtlasLineageInfo lineageInfo) {
        StringBuilder ret = new StringBuilder();

        for (LineageRelation relation : lineageInfo.getRelations()) {
            ret.append(relation.getFromEntityId()).append("->").append(relation.getToEntityId()).append(' ');
        }

        return ret.toString();
    }
}
