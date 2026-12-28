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
package org.apache.atlas.repository.store.graph.v2;

import org.apache.atlas.AtlasErrorCode;
import org.apache.atlas.exception.AtlasBaseException;
import org.apache.atlas.model.typedef.AtlasBaseTypeDef;
import org.apache.atlas.model.typedef.AtlasEntityDef;
import org.apache.atlas.model.typedef.AtlasEnumDef;
import org.apache.atlas.model.typedef.AtlasEnumDef.AtlasEnumElementDef;
import org.apache.atlas.model.typedef.AtlasStructDef;
import org.apache.atlas.type.AtlasTypeRegistry;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.Collections;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.fail;

public class AtlasEnumDefStoreV2Test {
    private AtlasTypeDefGraphStoreV2 typeDefStore;
    private AtlasEnumDefStoreV2      enumDefStore;

    @BeforeMethod
    public void setup() {
        typeDefStore = mock(AtlasTypeDefGraphStoreV2.class);
        enumDefStore = new AtlasEnumDefStoreV2(typeDefStore, mock(AtlasTypeRegistry.class));
    }

    @DataProvider
    public Object[][] builtInTypeNames() {
        Object[][] ret = new Object[AtlasBaseTypeDef.ATLAS_BUILTIN_TYPES.length][];

        for (int i = 0; i < ret.length; i++) {
            ret[i] = new Object[] {AtlasBaseTypeDef.ATLAS_BUILTIN_TYPES[i]};
        }

        return ret;
    }

    @Test
    public void testValidateTypeRejectsEnumNamedDate() throws AtlasBaseException {
        AtlasEnumDef enumDef = new AtlasEnumDef("date", "", "1.0", Collections.singletonList(new AtlasEnumElementDef("A", null, 1)));

        try {
            enumDefStore.validateType(enumDef);

            fail("validateType() should reject enum-def named 'date'");
        } catch (AtlasBaseException e) {
            assertEquals(e.getAtlasErrorCode(), AtlasErrorCode.TYPE_NAME_RESERVED_FOR_BUILTIN_TYPE);
        }
    }

    @Test(dataProvider = "builtInTypeNames")
    public void testCreateEnumWithBuiltInTypeNameIsRejected(String typeName) throws AtlasBaseException {
        AtlasEnumDef enumDef = new AtlasEnumDef(typeName, "", "1.0", Collections.singletonList(new AtlasEnumElementDef("A", null, 1)));

        try {
            enumDefStore.preCreate(enumDef);

            fail("enum-def with built-in type name '" + typeName + "' should have been rejected");
        } catch (AtlasBaseException e) {
            assertEquals(e.getAtlasErrorCode(), AtlasErrorCode.TYPE_NAME_RESERVED_FOR_BUILTIN_TYPE);
        }

        verify(typeDefStore, never()).createTypeVertex(enumDef);
        verify(typeDefStore, never()).findTypeVertexByName(anyString());
    }

    @Test
    public void testOtherTypeDefCategoriesWithBuiltInTypeNameAreRejected() {
        for (AtlasBaseTypeDef typeDef : new AtlasBaseTypeDef[] {new AtlasStructDef("date"), new AtlasEntityDef("int")}) {
            try {
                enumDefStore.validateType(typeDef);

                fail(typeDef.getCategory() + " with built-in type name '" + typeDef.getName() + "' should have been rejected");
            } catch (AtlasBaseException e) {
                assertEquals(e.getAtlasErrorCode(), AtlasErrorCode.TYPE_NAME_RESERVED_FOR_BUILTIN_TYPE);
            }
        }
    }

    @Test
    public void testEnumWithNonBuiltInTypeNameIsAccepted() throws AtlasBaseException {
        enumDefStore.validateType(new AtlasEnumDef("date_format", "", "1.0", Collections.singletonList(new AtlasEnumElementDef("A", null, 1))));
        enumDefStore.validateType(new AtlasEnumDef("Date", "", "1.0", Collections.singletonList(new AtlasEnumElementDef("A", null, 1))));
        enumDefStore.validateType(new AtlasEnumDef("int_unit", "", "1.0", Collections.singletonList(new AtlasEnumElementDef("A", null, 1))));
    }
}
