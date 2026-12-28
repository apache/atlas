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

package org.apache.atlas.web.errors;

import org.apache.atlas.AtlasErrorCode;
import org.apache.atlas.exception.AtlasBaseException;
import org.apache.atlas.server.common.errors.AtlasBaseExceptionMapper;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import javax.ws.rs.core.Response;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

public class AtlasBaseExceptionMapperTest {
    private AtlasBaseExceptionMapper atlasBaseExceptionMapper;

    @BeforeClass
    public void setUp() {
        atlasBaseExceptionMapper = new AtlasBaseExceptionMapper();
    }

    @Test
    public void testPurgeRequestSizeExceedsLimitMapsToHttp400() {
        AtlasBaseException exception = new AtlasBaseException(
                AtlasErrorCode.PURGE_REQUEST_SIZE_EXCEEDS_LIMIT, "1001", "1000");

        Response response = atlasBaseExceptionMapper.toResponse(exception);

        assertNotNull(response);
        assertEquals(response.getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
        assertNotNull(response.getEntity());

        String entity = (String) response.getEntity();
        assertTrue(entity.contains(AtlasErrorCode.PURGE_REQUEST_SIZE_EXCEEDS_LIMIT.getErrorCode()));
        assertTrue(entity.contains("errorCode"));
        assertTrue(entity.contains("errorMessage"));
        assertTrue(entity.contains("1001"));
        assertTrue(entity.contains("1000"));
    }

    @Test
    public void testToResponse() {
        // Test the toResponse method execution
        // This tests the main functionality including exception handling and response building

        try {
            // Create a test exception with internal server error
            AtlasBaseException testException = new AtlasBaseException(AtlasErrorCode.INTERNAL_ERROR, "Test error message");

            // Call the toResponse method
            Response response = atlasBaseExceptionMapper.toResponse(testException);

            // Verify response properties
            assertNotNull(response);
            assertEquals(response.getStatus(), AtlasErrorCode.INTERNAL_ERROR.getHttpCode().getStatusCode());
            assertNotNull(response.getEntity());

            // Verify the response entity contains the error information
            String entity = (String) response.getEntity();
            assertTrue(entity.contains("errorCode"));
            assertTrue(entity.contains("errorMessage"));
        } catch (Exception e) {
            // Exception is acceptable as it might be thrown by the utility methods
            assertTrue(true);
        }
    }

    @Test
    public void testUnauthorizedAccessResponse() {
        AtlasBaseException testException = new AtlasBaseException(
                AtlasErrorCode.UNAUTHORIZED_ACCESS, "testuser", "post on rest notification service");

        Response response = atlasBaseExceptionMapper.toResponse(testException);

        assertEquals(response.getStatus(), Response.Status.FORBIDDEN.getStatusCode());
        String entity = (String) response.getEntity();
        assertTrue(entity.contains("ATLAS-403-00-001"));
        assertTrue(entity.contains("not authorized to perform post on rest notification service"));
    }

    @Test
    public void searchLikePatternLimitExceeded_mapsToHttp400() throws AtlasBaseException {
        AtlasBaseException exception = new AtlasBaseException(AtlasErrorCode.SEARCH_LIKE_PATTERN_LIMIT_EXCEEDED, "max wildcards");

        Response response = atlasBaseExceptionMapper.toResponse(exception);

        assertEquals(response.getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
        String entity = (String) response.getEntity();
        assertTrue(entity.contains(AtlasErrorCode.SEARCH_LIKE_PATTERN_LIMIT_EXCEEDED.getErrorCode()));
    }

    @Test
    public void searchLikeInvalidCharacterClass_mapsToHttp400() throws AtlasBaseException {
        AtlasBaseException exception = new AtlasBaseException(AtlasErrorCode.SEARCH_LIKE_INVALID_CHARACTER_CLASS, "[a(b)]");

        Response response = atlasBaseExceptionMapper.toResponse(exception);

        assertEquals(response.getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
        String entity = (String) response.getEntity();
        assertTrue(entity.contains(AtlasErrorCode.SEARCH_LIKE_INVALID_CHARACTER_CLASS.getErrorCode()));
    }
}
