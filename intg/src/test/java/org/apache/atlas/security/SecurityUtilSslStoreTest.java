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
package org.apache.atlas.security;

import org.apache.commons.configuration2.MapConfiguration;
import org.testng.annotations.Test;

import java.util.HashMap;
import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class SecurityUtilSslStoreTest {
    @Test
    public void serverTruststoreFallsBackToLegacyTruststore() {
        Map<String, Object> configMap = new HashMap<>();

        configMap.put(SecurityProperties.TRUSTSTORE_FILE_KEY, "/legacy/truststore.jks");

        MapConfiguration config = new MapConfiguration(configMap);

        assertEquals(SecurityUtil.getServerTruststoreFile(config), "/legacy/truststore.jks");
    }

    @Test
    public void serverTruststoreUsesSingleEkuPropertyWhenPresent() {
        Map<String, Object> configMap = new HashMap<>();

        configMap.put(SecurityProperties.TRUSTSTORE_FILE_KEY, "/legacy/truststore.jks");
        configMap.put(SecurityProperties.SERVER_TRUSTSTORE_FILE_KEY, "/server/truststore.jks");

        MapConfiguration config = new MapConfiguration(configMap);

        assertEquals(SecurityUtil.getServerTruststoreFile(config), "/server/truststore.jks");
    }

    @Test
    public void clientKeystoreFallsBackToLegacyKeystore() {
        Map<String, Object> configMap = new HashMap<>();

        configMap.put(SecurityProperties.KEYSTORE_FILE_KEY, "/legacy/keystore.jks");

        MapConfiguration config = new MapConfiguration(configMap);

        assertEquals(SecurityUtil.getClientKeystoreFile(config), "/legacy/keystore.jks");
    }

    @Test
    public void clientKeystoreUsesSingleEkuPropertyWhenPresent() {
        Map<String, Object> configMap = new HashMap<>();

        configMap.put(SecurityProperties.KEYSTORE_FILE_KEY, "/legacy/keystore.jks");
        configMap.put(SecurityProperties.CLIENT_KEYSTORE_FILE_KEY, "/client/keystore.jks");

        MapConfiguration config = new MapConfiguration(configMap);

        assertEquals(SecurityUtil.getClientKeystoreFile(config), "/client/keystore.jks");
    }

    @Test
    public void clientTruststoreUsesLegacyTruststoreProperty() {
        Map<String, Object> configMap = new HashMap<>();

        configMap.put(SecurityProperties.TRUSTSTORE_FILE_KEY, "/client/truststore.jks");

        MapConfiguration config = new MapConfiguration(configMap);

        assertEquals(SecurityUtil.getClientTruststoreFile(config), "/client/truststore.jks");
    }

    @Test
    public void clientKeystoreConfiguredWhenSingleEkuPropertyPresent() {
        Map<String, Object> configMap = new HashMap<>();

        configMap.put(SecurityProperties.CLIENT_KEYSTORE_FILE_KEY, "/client/keystore.jks");

        MapConfiguration config = new MapConfiguration(configMap);

        assertTrue(SecurityUtil.isClientKeystoreConfigured(config));
    }
}
