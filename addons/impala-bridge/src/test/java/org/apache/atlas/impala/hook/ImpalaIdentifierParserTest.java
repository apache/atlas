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
package org.apache.atlas.impala.hook;

import org.testng.annotations.Test;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

public class ImpalaIdentifierParserTest {
    @Test
    public void testValidTableNames() {
        assertTrue(ImpalaIdentifierParser.isTableNameValid("my_table"));
        assertTrue(ImpalaIdentifierParser.isTableNameValid("my_db.my_table"));
    }

    @Test
    public void testReservedTableNamesAreInvalid() {
        assertFalse(ImpalaIdentifierParser.isTableNameValid("select"));
        assertFalse(ImpalaIdentifierParser.isTableNameValid("my_db.select"));
        assertFalse(ImpalaIdentifierParser.isTableNameValid("select.my_table"));
        assertFalse(ImpalaIdentifierParser.isTableNameValid("my_db.SELECT"));
    }

    @Test
    public void testMoreThanTwoPartsAreInvalid() {
        assertFalse(ImpalaIdentifierParser.isTableNameValid("a.b.c"));
    }

    @Test
    public void testEmptyPartIsInvalid() {
        assertFalse(ImpalaIdentifierParser.isTableNameValid("my_db."));
        assertFalse(ImpalaIdentifierParser.isTableNameValid("my_db..my_table"));
    }
}
