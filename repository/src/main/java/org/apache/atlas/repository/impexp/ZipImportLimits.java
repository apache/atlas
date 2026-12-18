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
package org.apache.atlas.repository.impexp;

import org.apache.atlas.AtlasConfiguration;

import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;

/**
 * Decompression limits for ZIP import, enforced while streaming so a crafted
 * archive fails fast instead of exhausting heap or temp-directory disk.
 * Limits are configurable; see AtlasConfiguration IMPORT_ZIP_* properties.
 * A limit of 0 or less means unlimited.
 */
class ZipImportLimits {
    private final int  maxEntries;
    private final long maxEntrySizeBytes;
    private final long maxTotalSizeBytes;

    private int  entryCount;
    private long totalSizeBytes;
    private long entitySizeBytes;

    ZipImportLimits() {
        this(AtlasConfiguration.IMPORT_ZIP_MAX_ENTRIES.getInt(),
                AtlasConfiguration.IMPORT_ZIP_MAX_ENTRY_SIZE_BYTES.getLong(),
                AtlasConfiguration.IMPORT_ZIP_MAX_TOTAL_SIZE_BYTES.getLong());
    }

    ZipImportLimits(int maxEntries, long maxEntrySizeBytes, long maxTotalSizeBytes) {
        this.maxEntries        = maxEntries;
        this.maxEntrySizeBytes = maxEntrySizeBytes;
        this.maxTotalSizeBytes = maxTotalSizeBytes;
    }

    void countEntry(String entryName) throws IOException {
        entryCount++;

        if (maxEntries > 0 && entryCount > maxEntries) {
            throw new LimitExceededException("ZIP import rejected: entry count exceeds limit of " + maxEntries
                    + " (" + AtlasConfiguration.IMPORT_ZIP_MAX_ENTRIES.getPropertyName() + "), at entry '" + entryName + "'");
        }
    }

    byte[] readEntry(InputStream inputStream, String entryName, MessageDigest digest) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        byte[]                buf = new byte[8192];
        long                  entrySizeBytes = 0;
        int                   n;

        while ((n = inputStream.read(buf, 0, buf.length)) > -1) {
            entrySizeBytes += n;
            checkSizes(entryName, entrySizeBytes, n);

            if (digest != null) {
                digest.update(buf, 0, n);
            }

            bos.write(buf, 0, n);
        }

        return bos.toByteArray();
    }

    void checkEntitySize(String payload) throws IOException {
        if (maxEntrySizeBytes > 0 && payload != null && payload.length() > maxEntrySizeBytes) {
            throw new LimitExceededException("ZIP import rejected: entity size exceeds limit of " + maxEntrySizeBytes
                    + " bytes (" + AtlasConfiguration.IMPORT_ZIP_MAX_ENTRY_SIZE_BYTES.getPropertyName() + ")");
        }
    }

    // For the streaming entities.json entry: no total cap (direct mode exists for
    // very large migrations), but each entity is bounded while it is read.
    // The parser resets the counter at the start of every entity.
    InputStream boundedStream(InputStream inputStream, String entryName) {
        return new FilterInputStream(inputStream) {
            @Override
            public int read() throws IOException {
                int b = super.read();

                if (b > -1) {
                    countEntityBytes(entryName, 1);
                }

                return b;
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                int n = super.read(b, off, len);

                if (n > 0) {
                    countEntityBytes(entryName, n);
                }

                return n;
            }
        };
    }

    void resetEntityCounter() {
        entitySizeBytes = 0;
    }

    private void countEntityBytes(String entryName, long bytesRead) throws IOException {
        entitySizeBytes += bytesRead;

        if (maxEntrySizeBytes > 0 && entitySizeBytes > maxEntrySizeBytes) {
            throw new LimitExceededException("ZIP import rejected: entity size in entry '" + entryName + "' exceeds per-entity limit of "
                    + maxEntrySizeBytes + " bytes (" + AtlasConfiguration.IMPORT_ZIP_MAX_ENTRY_SIZE_BYTES.getPropertyName() + ")");
        }
    }

    static class LimitExceededException extends IOException {
        LimitExceededException(String message) {
            super(message);
        }
    }

    private void checkSizes(String entryName, long entrySizeBytes, long bytesRead) throws IOException {
        if (maxEntrySizeBytes > 0 && entrySizeBytes > maxEntrySizeBytes) {
            throw new LimitExceededException("ZIP import rejected: entry '" + entryName + "' exceeds per-entry limit of "
                    + maxEntrySizeBytes + " bytes (" + AtlasConfiguration.IMPORT_ZIP_MAX_ENTRY_SIZE_BYTES.getPropertyName() + ")");
        }

        totalSizeBytes += bytesRead;

        if (maxTotalSizeBytes > 0 && totalSizeBytes > maxTotalSizeBytes) {
            throw new LimitExceededException("ZIP import rejected: total decompressed size exceeds limit of "
                    + maxTotalSizeBytes + " bytes (" + AtlasConfiguration.IMPORT_ZIP_MAX_TOTAL_SIZE_BYTES.getPropertyName() + ")");
        }
    }
}
