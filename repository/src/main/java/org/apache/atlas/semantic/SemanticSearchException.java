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

import org.apache.atlas.AtlasErrorCode;

public class SemanticSearchException extends Exception {
    private final boolean        retryable;
    private final AtlasErrorCode errorCode;

    public SemanticSearchException(String message) {
        this(message, null, false);
    }

    public SemanticSearchException(String message, boolean retryable) {
        this(message, null, retryable);
    }

    public SemanticSearchException(String message, Throwable cause) {
        this(message, cause, false);
    }

    public SemanticSearchException(String message, Throwable cause, boolean retryable) {
        this(message, cause, retryable, null);
    }

    /**
     * A failure reported to REST clients with this error code; the message is only logged on the server.
     */
    public SemanticSearchException(AtlasErrorCode errorCode, String message) {
        this(message, null, false, errorCode);
    }

    private SemanticSearchException(String message, Throwable cause, boolean retryable, AtlasErrorCode errorCode) {
        super(message, cause);
        this.retryable = retryable;
        this.errorCode = errorCode;
    }

    /**
     * The vector store refuses work for lack of resources (HTTP 429, an open ML circuit breaker, a full thread pool):
     * retryable, and not specific to the entity, so the indexer doesn't commit it.
     */
    public static SemanticSearchException storeOverloaded(String message) {
        return new SemanticSearchException(message, null, true, AtlasErrorCode.SEMANTIC_SEARCH_OVERLOADED);
    }

    public boolean isRetryable() {
        return retryable;
    }

    public boolean isStoreOverloaded() {
        return errorCode == AtlasErrorCode.SEMANTIC_SEARCH_OVERLOADED;
    }

    /**
     * @return the error code to report to REST clients, or null for an internal failure
     */
    public AtlasErrorCode getErrorCode() {
        return errorCode;
    }
}
