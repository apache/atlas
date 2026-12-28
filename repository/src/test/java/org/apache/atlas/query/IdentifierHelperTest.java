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
package org.apache.atlas.query;

import org.apache.atlas.AtlasConfiguration;
import org.apache.atlas.AtlasErrorCode;
import org.apache.atlas.BasicTestSetup;
import org.apache.atlas.exception.AtlasBaseException;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.fail;

public class IdentifierHelperTest {
    @Test
    public void likePatternToRegex_escapesReDoSLiteral() throws AtlasBaseException {
        assertEquals(IdentifierHelper.likePatternToRegex("a(a+)+$", false), "a\\(a\\+\\)\\+\\$");
    }

    @Test
    public void likePatternToRegex_wildcardsAndEscaping() throws AtlasBaseException {
        assertEquals(IdentifierHelper.likePatternToRegex("/sales_*", false), "\\/sales_.*");
        assertEquals(IdentifierHelper.likePatternToRegex("table[0-9]", false), "table[0-9]");
        assertEquals(IdentifierHelper.likePatternToRegex("table[0-2]", false), "table[0-2]");
        assertEquals(IdentifierHelper.likePatternToRegex("foo.bar*", false), "foo\\.bar.*");
        assertEquals(IdentifierHelper.likePatternToRegex("a***b", false), "a.*b");
        assertEquals(IdentifierHelper.likePatternToRegex("\"Tab*\"", true), "Tab.*");
    }

    @Test
    public void likePatternToRegex_characterClassWhitelist() throws AtlasBaseException {
        assertEquals(IdentifierHelper.likePatternToRegex("[a-z]", false), "[a-z]");
        assertEquals(IdentifierHelper.likePatternToRegex("[0-9a-f]", false), "[0-9a-f]");
        assertEquals(IdentifierHelper.likePatternToRegex("[^0-9]", false), "[^0-9]");
        assertEquals(IdentifierHelper.likePatternToRegex("[!0-9]", false), "[^0-9]");
        assertEquals(IdentifierHelper.likePatternToRegex("table[0-9", false), "table\\[0-9");
        assertEquals(IdentifierHelper.likePatternToRegex("x]y", false), "x\\]y");
    }

    @Test
    public void likePatternToRegex_rejectsInvalidCharacterClasses() {
        assertInvalidLike("[a(b)]", AtlasErrorCode.SEARCH_LIKE_INVALID_CHARACTER_CLASS);
        assertInvalidLike("[]", AtlasErrorCode.SEARCH_LIKE_INVALID_CHARACTER_CLASS);
        assertInvalidLike("[z-a]", AtlasErrorCode.SEARCH_LIKE_INVALID_CHARACTER_CLASS);
        assertInvalidLike("[.]", AtlasErrorCode.SEARCH_LIKE_INVALID_CHARACTER_CLASS);
        assertInvalidLike("[0-9-]", AtlasErrorCode.SEARCH_LIKE_INVALID_CHARACTER_CLASS);
    }

    @Test
    public void likePatternToRegex_enforcesLimits() {
        StringBuilder overlong = new StringBuilder();

        for (int i = 0; i <= AtlasConfiguration.SEARCH_LIKE_MAX_LENGTH.getInt(); i++) {
            overlong.append('a');
        }

        assertInvalidLike(overlong.toString(), AtlasErrorCode.SEARCH_LIKE_PATTERN_LIMIT_EXCEEDED);

        StringBuilder manyWildcards = new StringBuilder();

        for (int i = 0; i <= AtlasConfiguration.SEARCH_LIKE_MAX_WILDCARDS.getInt(); i++) {
            manyWildcards.append('?');
        }

        assertInvalidLike(manyWildcards.toString(), AtlasErrorCode.SEARCH_LIKE_PATTERN_LIMIT_EXCEEDED);

        StringBuilder overlongCharClass = new StringBuilder("[");

        for (int i = 0; i <= AtlasConfiguration.SEARCH_LIKE_CHAR_CLASS_MAX_LENGTH.getInt(); i++) {
            overlongCharClass.append('a');
        }

        overlongCharClass.append(']');

        assertInvalidLike(overlongCharClass.toString(), AtlasErrorCode.SEARCH_LIKE_PATTERN_LIMIT_EXCEEDED);
    }

    @Test
    public void likePatternToRegex_unclosedBracketsDoNotCountAsWildcards() throws AtlasBaseException {
        int maxWildcards = AtlasConfiguration.SEARCH_LIKE_MAX_WILDCARDS.getInt();
        StringBuilder pattern = new StringBuilder();

        for (int i = 0; i < maxWildcards; i++) {
            pattern.append('?');
        }

        for (int i = 0; i < maxWildcards + 1; i++) {
            pattern.append('[');
        }

        IdentifierHelper.likePatternToRegex(pattern.toString(), false);
    }

    @Test
    public void likePatternToRegex_consecutiveAsterisksCountAsOneWildcard() throws AtlasBaseException {
        int maxWildcards = AtlasConfiguration.SEARCH_LIKE_MAX_WILDCARDS.getInt();

        StringBuilder oneRun = new StringBuilder("a");

        for (int i = 0; i < maxWildcards + 5; i++) {
            oneRun.append('*');
        }

        oneRun.append('b');

        assertEquals(IdentifierHelper.likePatternToRegex(oneRun.toString(), false), "a.*b");

        StringBuilder maxRuns = new StringBuilder();

        for (int i = 0; i < maxWildcards; i++) {
            maxRuns.append('a').append("***");
        }

        IdentifierHelper.likePatternToRegex(maxRuns.toString(), false);

        maxRuns.append('a').append("***");

        assertInvalidLike(maxRuns.toString(), AtlasErrorCode.SEARCH_LIKE_PATTERN_LIMIT_EXCEEDED);
    }

    private static void assertInvalidLike(String pattern, AtlasErrorCode expectedCode) {
        try {
            IdentifierHelper.likePatternToRegex(pattern, false);

            fail("Expected AtlasBaseException for pattern: " + pattern);
        } catch (AtlasBaseException e) {
            assertEquals(e.getAtlasErrorCode(), expectedCode);

            if (expectedCode == AtlasErrorCode.SEARCH_LIKE_PATTERN_LIMIT_EXCEEDED) {
                BasicTestSetup.assertSearchLikePatternLimitExceeded(e);
            } else if (expectedCode == AtlasErrorCode.SEARCH_LIKE_INVALID_CHARACTER_CLASS) {
                BasicTestSetup.assertSearchLikeInvalidCharacterClass(e);
            }
        }
    }
}
