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

import org.apache.atlas.ApplicationProperties;
import org.apache.atlas.AtlasConfiguration;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.CRC32;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

public class ZipImportLimitsTest {
    private static final String ORDER_ENTRY = "atlas-export-order.json";

    @BeforeMethod
    public void setUp() throws Exception {
        clearLimits();
    }

    @AfterMethod
    public void tearDown() throws Exception {
        clearLimits();
    }

    @Test(timeOut = 10000)
    public void duplicateEntriesDoNotHangAndAreRejected() throws Exception {
        try {
            new ZipSource(new ByteArrayInputStream(zipWithDuplicateEntry()));
            fail("expected IOException for duplicate entry");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("duplicate entry"), e.getMessage());
        }
    }

    @Test(timeOut = 10000)
    public void backingDirectoryDuplicateEntriesAreRejected() throws Exception {
        Path tempDir = Files.createTempDirectory("atlas-import-limits-test");

        try {
            new ZipSourceWithBackingDirectory(new ByteArrayInputStream(zipWithDuplicateEntry()), tempDir.toString());
            fail("expected IOException for duplicate entry");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("duplicate entry"), e.getMessage());
        } finally {
            deleteRecursively(tempDir);
        }
    }

    @Test
    public void backingDirectoryPathTraversalIsRejected() throws Exception {
        Path tempDir = Files.createTempDirectory("atlas-import-limits-test");

        try {
            new ZipSourceWithBackingDirectory(new ByteArrayInputStream(zip("../../atlas-import-escape.json", "{}")), tempDir.toString());
            fail("expected IOException for entry outside temp directory");
        } catch (IOException e) {
            assertNotNull(e.getCause());
        } finally {
            deleteRecursively(tempDir);
        }
    }

    @Test
    public void entrySizeLimitIsEnforced() throws Exception {
        setLimit(AtlasConfiguration.IMPORT_ZIP_MAX_ENTRY_SIZE_BYTES, 16);

        try {
            new ZipSource(new ByteArrayInputStream(zip(ORDER_ENTRY, "[\"guid-1\"]", "guid-1.json", repeat("x", 1024))));
            fail("expected IOException for oversized entry");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("per-entry limit"), e.getMessage());
        }
    }

    @Test
    public void totalSizeLimitIsEnforced() throws Exception {
        setLimit(AtlasConfiguration.IMPORT_ZIP_MAX_TOTAL_SIZE_BYTES, 64);

        try {
            new ZipSource(new ByteArrayInputStream(zip(ORDER_ENTRY, "[\"guid-1\"]", "guid-1.json", repeat("x", 1024))));
            fail("expected IOException for oversized total");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("total decompressed size"), e.getMessage());
        }
    }

    @Test
    public void entryCountLimitIsEnforced() throws Exception {
        setLimit(AtlasConfiguration.IMPORT_ZIP_MAX_ENTRIES, 1);

        try {
            new ZipSource(new ByteArrayInputStream(zip(ORDER_ENTRY, "[\"guid-1\"]", "guid-1.json", "{}")));
            fail("expected IOException for too many entries");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("entry count"), e.getMessage());
        }
    }

    @Test
    public void backingDirectoryEntrySizeLimitIsEnforced() throws Exception {
        setLimit(AtlasConfiguration.IMPORT_ZIP_MAX_ENTRY_SIZE_BYTES, 16);

        Path tempDir = Files.createTempDirectory("atlas-import-limits-test");

        try {
            new ZipSourceWithBackingDirectory(new ByteArrayInputStream(zip(ORDER_ENTRY, "[\"guid-1\"]", "guid-1.json", repeat("x", 1024))), tempDir.toString());
            fail("expected IOException for oversized entry");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("per-entry limit"), e.getMessage());
        } finally {
            deleteRecursively(tempDir);
        }
    }

    @Test
    public void directTypesDefSizeLimitIsEnforced() throws Exception {
        setLimit(AtlasConfiguration.IMPORT_ZIP_MAX_ENTRY_SIZE_BYTES, 16);

        try {
            new ZipSourceDirect(new ByteArrayInputStream(zip("atlas-typesdef.json", repeat("x", 1024), "entities.json", "[{}]")), 1);
            fail("expected IOException for oversized typesdef entry");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("per-entry limit"), e.getMessage());
        }
    }

    @Test
    public void directEntitySizeLimitIsEnforced() throws Exception {
        setLimit(AtlasConfiguration.IMPORT_ZIP_MAX_ENTRY_SIZE_BYTES, 64);

        String entity = "{\"entity\":{\"typeName\":\"hive_db\",\"attributes\":{\"name\":\"" + repeat("x", 256) + "\"}}}";

        try {
            ZipSourceDirect zipSourceDirect = new ZipSourceDirect(new ByteArrayInputStream(zip("entities.json", "[" + entity + ",{}]")), 1);

            assertNotNull(zipSourceDirect);

            zipSourceDirect.getNextEntityWithExtInfo();
            fail("expected failure for oversized entity");
        } catch (IllegalStateException | IOException e) {
            assertTrue(e.getMessage().contains("entity size"), e.getMessage());
        }
    }

    private void deleteRecursively(Path dir) throws IOException {
        if (Files.exists(dir)) {
            try (java.util.stream.Stream<Path> paths = Files.walk(dir)) {
                paths.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException ignored) {
                    }
                });
            }
        }
    }

    private void setLimit(AtlasConfiguration configuration, long value) throws Exception {
        ApplicationProperties.get().setProperty(configuration.getPropertyName(), value);
    }

    private void clearLimits() throws Exception {
        ApplicationProperties.get().clearProperty(AtlasConfiguration.IMPORT_ZIP_MAX_ENTRIES.getPropertyName());
        ApplicationProperties.get().clearProperty(AtlasConfiguration.IMPORT_ZIP_MAX_ENTRY_SIZE_BYTES.getPropertyName());
        ApplicationProperties.get().clearProperty(AtlasConfiguration.IMPORT_ZIP_MAX_TOTAL_SIZE_BYTES.getPropertyName());
    }

    private String repeat(String s, int count) {
        StringBuilder builder = new StringBuilder();

        for (int i = 0; i < count; i++) {
            builder.append(s);
        }

        return builder.toString();
    }

    private byte[] zip(String... nameAndContent) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();

        try (ZipOutputStream zos = new ZipOutputStream(bos)) {
            for (int i = 0; i < nameAndContent.length; i += 2) {
                zos.putNextEntry(new ZipEntry(nameAndContent[i]));
                zos.write(nameAndContent[i + 1].getBytes(StandardCharsets.UTF_8));
                zos.closeEntry();
            }
        }

        return bos.toByteArray();
    }

    // ZipOutputStream rejects duplicate names, so build a stored (uncompressed)
    // ZIP by hand: export-order entry, then the same entity entry twice.
    private byte[] zipWithDuplicateEntry() throws IOException {
        ByteArrayOutputStream bos     = new ByteArrayOutputStream();
        ByteArrayOutputStream central = new ByteArrayOutputStream();
        String[][]            entries = {
                {ORDER_ENTRY, "[\"guid-1\"]"},
                {"guid-1.json", "{\"entity\":{\"guid\":\"guid-1\"}}"},
                {"guid-1.json", "{\"entity\":{\"guid\":\"guid-1\"}}"}
        };

        for (String[] entry : entries) {
            byte[] name    = entry[0].getBytes(StandardCharsets.UTF_8);
            byte[] content = entry[1].getBytes(StandardCharsets.UTF_8);
            CRC32  crc     = new CRC32();

            crc.update(content);

            int offset = bos.size();

            writeInt(bos, 0x04034b50);
            writeShort(bos, 20);
            writeShort(bos, 0);
            writeShort(bos, 0); // stored
            writeShort(bos, 0);
            writeShort(bos, 0);
            writeInt(bos, (int) crc.getValue());
            writeInt(bos, content.length);
            writeInt(bos, content.length);
            writeShort(bos, name.length);
            writeShort(bos, 0);
            bos.write(name);
            bos.write(content);

            writeInt(central, 0x02014b50);
            writeShort(central, 20);
            writeShort(central, 20);
            writeShort(central, 0);
            writeShort(central, 0);
            writeShort(central, 0);
            writeShort(central, 0);
            writeInt(central, (int) crc.getValue());
            writeInt(central, content.length);
            writeInt(central, content.length);
            writeShort(central, name.length);
            writeShort(central, 0);
            writeShort(central, 0);
            writeShort(central, 0);
            writeShort(central, 0);
            writeInt(central, 0);
            writeInt(central, offset);
            central.write(name);
        }

        int centralOffset = bos.size();

        bos.write(central.toByteArray());

        writeInt(bos, 0x06054b50);
        writeShort(bos, 0);
        writeShort(bos, 0);
        writeShort(bos, entries.length);
        writeShort(bos, entries.length);
        writeInt(bos, central.size());
        writeInt(bos, centralOffset);
        writeShort(bos, 0);

        return bos.toByteArray();
    }

    private void writeShort(ByteArrayOutputStream bos, int value) {
        bos.write(value & 0xff);
        bos.write((value >> 8) & 0xff);
    }

    private void writeInt(ByteArrayOutputStream bos, int value) {
        bos.write(value & 0xff);
        bos.write((value >> 8) & 0xff);
        bos.write((value >> 16) & 0xff);
        bos.write((value >> 24) & 0xff);
    }
}
