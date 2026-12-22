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

import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class AtlasGraphUtilsV2Test {
    @Test
    public void testBooleanParserValidValues() {
        List<String> failedMsgList = new ArrayList<>();

        List<Boolean> result = AtlasGraphUtilsV2.booleanParser(new String[] {"true", "false", "TRUE", "False"}, failedMsgList, 1);

        assertEquals(result, Arrays.asList(true, false, true, false));
        assertTrue(failedMsgList.isEmpty());
    }

    @Test
    public void testBooleanParserInvalidValuesAreReportedNotImportedAsFalse() {
        List<String> failedMsgList = new ArrayList<>();

        List<Boolean> result = AtlasGraphUtilsV2.booleanParser(new String[] {"true", "ture", "yes", "1", " true", ""}, failedMsgList, 7);

        assertEquals(result, Arrays.asList(true));
        assertEquals(failedMsgList.size(), 5);
        assertTrue(failedMsgList.get(0).contains("ture"));
        assertTrue(failedMsgList.get(0).contains("line #7"));
        assertTrue(failedMsgList.get(1).contains("yes"));
        assertTrue(failedMsgList.get(2).contains("1"));
        assertTrue(failedMsgList.get(3).contains(" true"));
        assertTrue(failedMsgList.get(4).contains("line #7"));
    }
}
