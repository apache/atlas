/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.atlas.repository.store.graph.v2.tasks;

import org.apache.atlas.RequestContext;
import org.apache.atlas.exception.AtlasBaseException;
import org.apache.atlas.exception.EntityNotFoundException;
import org.apache.atlas.model.instance.AtlasEntity.Status;
import org.apache.atlas.model.instance.AtlasRelationship;
import org.apache.atlas.model.tasks.AtlasTask;
import org.apache.atlas.repository.graph.GraphHelper;
import org.apache.atlas.repository.graphdb.AtlasGraph;
import org.apache.atlas.repository.graphdb.AtlasVertex;
import org.apache.atlas.repository.store.graph.AtlasRelationshipStore;
import org.apache.atlas.repository.store.graph.v1.DeleteHandlerDelegate;
import org.apache.atlas.repository.store.graph.v2.AtlasGraphUtilsV2;
import org.apache.atlas.repository.store.graph.v2.EntityGraphMapper;
import org.apache.atlas.tasks.AbstractTask;
import org.apache.atlas.type.AtlasType;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import static org.apache.atlas.model.tasks.AtlasTask.Status.COMPLETE;
import static org.apache.atlas.model.tasks.AtlasTask.Status.FAILED;
import static org.apache.atlas.repository.store.graph.v2.tasks.ClassificationPropagateTaskFactory.CLASSIFICATION_PROPAGATION_RELATIONSHIP_UPDATE;

public abstract class ClassificationTask extends AbstractTask {
    private static final Logger LOG = LoggerFactory.getLogger(ClassificationTask.class);

    public static final String PARAM_ENTITY_GUID              = "entityGuid";
    public static final String PARAM_CLASSIFICATION_VERTEX_ID = "classificationVertexId";
    public static final String PARAM_CLASSIFICATION_NAME      = "classificationName";
    public static final String PARAM_RELATIONSHIP_GUID        = "relationshipGuid";
    public static final String PARAM_RELATIONSHIP_OBJECT      = "relationshipObject";
    public static final String PARAM_RELATIONSHIP_EDGE_ID     = "relationshipEdgeId";
    public static final String PARAM_OLD_TAG_PROPAGATION      = "oldTagPropagation";
    public static final String PARAM_OLD_BLOCKED_CLASSIFICATIONS = "oldBlockedClassifications";
    public static final String PARAM_IMPORT_IN_PROGRESS       = "isImportInProgress";
    public static final boolean DEFAULT_IMPORT_IN_PROGRESS    = false;

    protected final AtlasGraph             graph;
    protected final EntityGraphMapper      entityGraphMapper;
    protected final DeleteHandlerDelegate  deleteDelegate;
    protected final AtlasRelationshipStore relationshipStore;

    public ClassificationTask(AtlasTask task, AtlasGraph graph, EntityGraphMapper entityGraphMapper, DeleteHandlerDelegate deleteDelegate, AtlasRelationshipStore relationshipStore) {
        super(task);

        this.graph             = graph;
        this.entityGraphMapper = entityGraphMapper;
        this.deleteDelegate    = deleteDelegate;
        this.relationshipStore = relationshipStore;
    }

    protected static boolean isEntityActiveAndExists(AtlasGraph graph, String entityGuid) {
        if (StringUtils.isEmpty(entityGuid)) {
            return false;
        }

        AtlasVertex vertex = AtlasGraphUtilsV2.findByGuid(graph, entityGuid);

        if (vertex == null) {
            return false;
        }

        return GraphHelper.getStatus(vertex) == Status.ACTIVE;
    }

    protected static boolean isClassificationVertexValid(AtlasGraph graph, String classificationVertexId) {
        if (StringUtils.isEmpty(classificationVertexId)) {
            return false;
        }

        return graph.getVertex(classificationVertexId) != null;
    }

    public static Map<String, Object> toParameters(String entityGuid, String classificationVertexId, String relationshipGuid, String classificationName) {
        return toParameters(entityGuid, classificationVertexId, relationshipGuid, classificationName, false);
    }

    public static Map<String, Object> toParameters(String entityGuid, String classificationVertexId, String relationshipGuid, String classificationName, boolean  isImportInProgress) {
        Map<String, Object> ret = new HashMap<>();

        ret.put(PARAM_ENTITY_GUID, entityGuid);
        ret.put(PARAM_CLASSIFICATION_VERTEX_ID, classificationVertexId);
        ret.put(PARAM_CLASSIFICATION_NAME, classificationName);
        ret.put(PARAM_RELATIONSHIP_GUID, relationshipGuid);
        ret.put(PARAM_IMPORT_IN_PROGRESS, isImportInProgress);

        return ret;
    }

    public static Map<String, Object> toParameters(String relationshipEdgeId, AtlasRelationship relationship) {
        return toParameters(relationshipEdgeId, relationship, null, null);
    }

    public static Map<String, Object> toParameters(String relationshipEdgeId, AtlasRelationship relationship, String oldTagPropagation, java.util.List<String> oldBlockedClassifications) {
        Map<String, Object>  ret = new HashMap<>();

        ret.put(PARAM_RELATIONSHIP_EDGE_ID, relationshipEdgeId);
        ret.put(PARAM_RELATIONSHIP_OBJECT, AtlasType.toJson(relationship));

        if (oldTagPropagation != null) {
            ret.put(PARAM_OLD_TAG_PROPAGATION, oldTagPropagation);
        }
        if (oldBlockedClassifications != null) {
            ret.put(PARAM_OLD_BLOCKED_CLASSIFICATIONS, AtlasType.toJson(oldBlockedClassifications));
        }

        return ret;
    }

    protected void setStatus(AtlasTask.Status status) {
        super.setStatus(status);

        try {
            if (Objects.equals(getTaskType(), CLASSIFICATION_PROPAGATION_RELATIONSHIP_UPDATE)) {
                entityGraphMapper.removePendingTaskFromEdge((String) getTaskDef().getParameters().get(PARAM_RELATIONSHIP_EDGE_ID), getTaskGuid());
            } else {
                entityGraphMapper.removePendingTaskFromEntity((String) getTaskDef().getParameters().get(PARAM_ENTITY_GUID), getTaskGuid());
            }
        } catch (EntityNotFoundException | AtlasBaseException e) {
            LOG.error("Error updating associated element for: {}", getTaskGuid(), e);
        }
    }

    @Override
    public AtlasTask.Status perform() throws Exception {
        RequestContext.clear();

        Map<String, Object> params = getTaskDef().getParameters();

        if (MapUtils.isEmpty(params)) {
            LOG.warn("Task: {}: Unable to process task: Parameters is not readable!", getTaskGuid());

            return FAILED;
        }

        String userName = getTaskDef().getCreatedBy();

        if (StringUtils.isEmpty(userName)) {
            LOG.warn("Task: {}: Unable to process task as user name is empty!", getTaskGuid());

            return FAILED;
        }

        Object obj = params.get(PARAM_IMPORT_IN_PROGRESS);
        if (obj != null) {
            LOG.debug("Task: {}: Setting import progress set to: {}", getTaskGuid(), obj);
            RequestContext.get().setImportInProgress((Boolean) obj);
        } else {
            RequestContext.get().setImportInProgress(DEFAULT_IMPORT_IN_PROGRESS);
        }

        RequestContext.get().setUser(userName, null);

        try {
            if (!validate()) {
                LOG.warn("Task: {}: Skipping — preconditions no longer met", getTaskGuid());

                setStatus(COMPLETE);

                return getStatus();
            }

            run(params);

            setStatus(COMPLETE);
        } catch (Exception e) {
            LOG.error("Task: {}: Error performing task!", getTaskGuid(), e);

            setStatus(FAILED);

            throw e;
        } finally {
            graph.commit();
            RequestContext.clear();
        }

        return getStatus();
    }

    protected abstract void run(Map<String, Object> parameters) throws AtlasBaseException;
}
