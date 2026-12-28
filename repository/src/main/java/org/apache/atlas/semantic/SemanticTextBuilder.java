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

import org.apache.atlas.AtlasConfiguration;
import org.apache.atlas.glossary.GlossaryUtils;
import org.apache.atlas.repository.graph.GraphHelper;
import org.apache.atlas.repository.graphdb.AtlasEdge;
import org.apache.atlas.repository.graphdb.AtlasEdgeDirection;
import org.apache.atlas.repository.graphdb.AtlasVertex;
import org.apache.atlas.repository.store.graph.v2.AtlasGraphUtilsV2;
import org.apache.atlas.type.AtlasStructType.AtlasAttribute;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.apache.atlas.repository.Constants.CLASSIFICATION_TEXT_KEY;
import static org.apache.atlas.repository.Constants.CUSTOM_ATTRIBUTES_PROPERTY_KEY;
import static org.apache.atlas.repository.Constants.INTERNAL_PROPERTY_KEY_PREFIX;
import static org.apache.atlas.repository.Constants.LABELS_PROPERTY_KEY;

/**
 * Builds embeddable text directly from JanusGraph vertex properties without typedef registry access.
 */
@Component
public class SemanticTextBuilder {
    private static final Logger LOG = LoggerFactory.getLogger(SemanticTextBuilder.class);

    private static final String TEXT_DELIMITER = " ";
    private static final int    MAX_TEXT_CHARS = 8000;

    private static final int MAX_TYPE_NAME_CHARS           = 100;
    private static final int MAX_ATTRIBUTE_VALUE_CHARS     = 300;
    private static final int MAX_CLASSIFICATION_TEXT_CHARS = 500;
    private static final int MAX_LABELS_CHARS              = 500;
    private static final int MAX_CUSTOM_ATTRIBUTES_CHARS   = 500;
    private static final int MAX_GLOSSARY_TERM_COUNT       = 20; // assigned terms read per entity
    private static final int MAX_GLOSSARY_TERM_CHARS       = 200;

    private static final String STRING_INDEX_PREFIX = String.valueOf(AtlasAttribute.VERTEX_PROPERTY_PREFIX_STRING_INDEX_TYPE);

    /** Encoded vertex properties for {@link org.apache.atlas.model.glossary.AtlasGlossaryTerm}. */
    private static final String GLOSSARY_TERM_DISPLAY_NAME_ATTR       = GlossaryUtils.ATLAS_GLOSSARY_TERM_TYPENAME + ".name";
    private static final String GLOSSARY_TERM_ABBREVIATION_ATTR       = GlossaryUtils.ATLAS_GLOSSARY_TERM_TYPENAME + ".abbreviation";
    private static final String GLOSSARY_TERM_SHORT_DESCRIPTION_ATTR  = GlossaryUtils.ATLAS_GLOSSARY_TERM_TYPENAME + ".shortDescription";
    private static final String GLOSSARY_TERM_LONG_DESCRIPTION_ATTR   = GlossaryUtils.ATLAS_GLOSSARY_TERM_TYPENAME + ".longDescription";

    // Attribute vertex properties are named <definingType>.<attribute>, or <definingType>.__s_<attribute> for string
    // attributes with indexType STRING (Asset.__s_name), so matching on the attribute name also covers types that
    // don't extend Asset (my_type.name) and type-specific text (hive_table.comment). Only the configured attributes are
    // embedded, in the configured order: small embedding models only read the first ~128-512 tokens.
    private final List<String> attributeNames;

    public SemanticTextBuilder() {
        this(AtlasConfiguration.SEMANTIC_ENABLED.getBoolean());
    }

    // Atlas creates this bean even with semantic search disabled, when the list is never used: don't read it then
    private SemanticTextBuilder(boolean semanticEnabled) {
        this.attributeNames = parseTextAttributes(semanticEnabled ? AtlasConfiguration.SEMANTIC_TEXT_ATTRIBUTES.getStringArray() : new String[0]);

        if (semanticEnabled) {
            LOG.info("Semantic text attributes ({}): {}", AtlasConfiguration.SEMANTIC_TEXT_ATTRIBUTES.getPropertyName(), this.attributeNames);
        }
    }

    SemanticTextBuilder(String... attributeNames) {
        this.attributeNames = parseTextAttributes(attributeNames);
    }

    /**
     * Throws IllegalArgumentException for entries that can never match an attribute: a type-qualified name
     * (hive_table.comment: the type is ignored, use comment) or an internal property (__guid). Blank entries are
     * ignored; none at all means the default list.
     */
    static List<String> parseTextAttributes(String... attributeNames) {
        Set<String>  names   = new LinkedHashSet<>();
        List<String> invalid = new ArrayList<>();

        for (String name : attributeNames) {
            if (StringUtils.isBlank(name)) {
                continue;
            }

            String trimmed = name.trim();
            if (trimmed.contains(".") || trimmed.startsWith(INTERNAL_PROPERTY_KEY_PREFIX)) {
                invalid.add(trimmed);
            } else {
                names.add(trimmed);
            }
        }

        if (!invalid.isEmpty()) {
            throw new IllegalArgumentException(AtlasConfiguration.SEMANTIC_TEXT_ATTRIBUTES.getPropertyName() + " has invalid entries " + invalid
                    + ": list attribute names without the type (comment, not hive_table.comment); internal properties (__...) can't be embedded");
        }

        if (names.isEmpty()) {
            names.addAll(Arrays.asList(StringUtils.split(AtlasConfiguration.SEMANTIC_TEXT_ATTRIBUTES.getDefaultValue().toString(), ',')));
        }

        return new ArrayList<>(names);
    }

    public String buildText(AtlasVertex vertex) {
        if (vertex == null) {
            return "";
        }

        // the entity's own attributes first, so classifications and terms can't push them past MAX_TEXT_CHARS
        List<String> tokens = new ArrayList<>();
        appendToken(tokens, AtlasGraphUtilsV2.getTypeName(vertex), MAX_TYPE_NAME_CHARS);
        appendAttributes(tokens, vertex);
        // Atlas keeps the type names and attribute values of all classifications (own and propagated) here
        appendVertexProperty(tokens, vertex, CLASSIFICATION_TEXT_KEY, MAX_CLASSIFICATION_TEXT_CHARS);
        appendVertexProperty(tokens, vertex, LABELS_PROPERTY_KEY, MAX_LABELS_CHARS);
        appendVertexProperty(tokens, vertex, CUSTOM_ATTRIBUTES_PROPERTY_KEY, MAX_CUSTOM_ATTRIBUTES_CHARS);
        appendGlossaryTerms(tokens, vertex);

        return truncate(String.join(TEXT_DELIMITER, tokens));
    }

    // once the text is full, stop reading more vertices: the rest would be truncated anyway
    private static boolean isFull(List<String> tokens) {
        return tokens.stream().mapToInt(token -> token.length() + TEXT_DELIMITER.length()).sum() >= MAX_TEXT_CHARS;
    }

    private static void appendGlossaryTerms(List<String> tokens, AtlasVertex entityVertex) {
        for (AtlasEdge edge : GraphHelper.getActiveTermAssignmentEdges(entityVertex, AtlasEdgeDirection.IN, MAX_GLOSSARY_TERM_COUNT)) {
            if (isFull(tokens)) {
                return;
            }

            if (edge == null) {
                continue;
            }

            AtlasVertex termVertex = edge.getOutVertex();
            if (termVertex == null) {
                continue;
            }

            appendGlossaryTermText(tokens, termVertex);
        }
    }

    // only the assigned term itself: terms linked to it (synonyms, related, antonyms, ...) are not followed, so a
    // change to a linked term never needs a second-level fan-out
    private static void appendGlossaryTermText(List<String> tokens, AtlasVertex termVertex) {
        appendToken(tokens, AtlasGraphUtilsV2.getEncodedProperty(termVertex, GLOSSARY_TERM_DISPLAY_NAME_ATTR, String.class), MAX_GLOSSARY_TERM_CHARS);
        appendToken(tokens, AtlasGraphUtilsV2.getEncodedProperty(termVertex, GLOSSARY_TERM_ABBREVIATION_ATTR, String.class), MAX_GLOSSARY_TERM_CHARS);
        appendToken(tokens, AtlasGraphUtilsV2.getEncodedProperty(termVertex, GLOSSARY_TERM_SHORT_DESCRIPTION_ATTR, String.class), MAX_GLOSSARY_TERM_CHARS);
        appendToken(tokens, AtlasGraphUtilsV2.getEncodedProperty(termVertex, GLOSSARY_TERM_LONG_DESCRIPTION_ATTR, String.class), MAX_GLOSSARY_TERM_CHARS);
    }

    private void appendAttributes(List<String> tokens, AtlasVertex vertex) {
        Collection<? extends String> propertyKeys = vertex.getPropertyKeys();
        if (propertyKeys == null) {
            return;
        }

        for (String attributeName : attributeNames) {
            for (String propertyKey : propertyKeys) {
                if (propertyKey != null && !propertyKey.startsWith(INTERNAL_PROPERTY_KEY_PREFIX) && attributeName.equals(attributeNameOf(propertyKey))) {
                    appendStringProperty(tokens, vertex, propertyKey);
                }
            }
        }
    }

    // unique shadow copies (Referenceable.__u_qualifiedName) keep their prefix, so they never match an attribute name
    private static String attributeNameOf(String propertyKey) {
        String attribute = propertyKey.substring(propertyKey.lastIndexOf('.') + 1);

        return attribute.startsWith(STRING_INDEX_PREFIX) ? attribute.substring(STRING_INDEX_PREFIX.length()) : attribute;
    }

    // getProperty() casts unchecked: read as Object, so a non-string value is skipped instead of throwing
    private static void appendStringProperty(List<String> tokens, AtlasVertex vertex, String propertyKey) {
        Object value = vertex.getProperty(propertyKey, Object.class);
        if (value instanceof String) {
            appendToken(tokens, (String) value, MAX_ATTRIBUTE_VALUE_CHARS);
        }
    }

    private static void appendVertexProperty(List<String> tokens, AtlasVertex vertex, String propertyKey, int maxChars) {
        appendToken(tokens, AtlasGraphUtilsV2.getEncodedProperty(vertex, propertyKey, String.class), maxChars);
    }

    // a value already in the text (name repeated as displayName, a term name equal to the entity's name) is skipped:
    // it would only use up the few tokens small models read. Case is ignored, as uncased models (MiniLM) do.
    private static void appendToken(List<String> tokens, String token, int maxTokenChars) {
        if (StringUtils.isBlank(token)) {
            return;
        }

        String trimmed = token.trim();
        String value   = trimmed.substring(0, Math.min(trimmed.length(), maxTokenChars));
        if (tokens.stream().noneMatch(value::equalsIgnoreCase)) {
            tokens.add(value);
        }
    }

    private static String truncate(String text) {
        if (text.length() <= MAX_TEXT_CHARS) {
            return text;
        }
        return text.substring(0, MAX_TEXT_CHARS);
    }
}
