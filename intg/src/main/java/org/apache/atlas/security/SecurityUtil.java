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

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.alias.CredentialProvider;
import org.apache.hadoop.security.alias.CredentialProviderFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

import static org.apache.atlas.security.SecurityProperties.CERT_STORES_CREDENTIAL_PROVIDER_PATH;
import static org.apache.atlas.security.SecurityProperties.CLIENT_KEYSTORE_FILE_KEY;
import static org.apache.atlas.security.SecurityProperties.CLIENT_KEYSTORE_PASSWORD_KEY;
import static org.apache.atlas.security.SecurityProperties.DEFATULT_TRUSTORE_FILE_LOCATION;
import static org.apache.atlas.security.SecurityProperties.DEFAULT_KEYSTORE_FILE_LOCATION;
import static org.apache.atlas.security.SecurityProperties.KEYSTORE_FILE_KEY;
import static org.apache.atlas.security.SecurityProperties.KEYSTORE_PASSWORD_KEY;
import static org.apache.atlas.security.SecurityProperties.SERVER_TRUSTSTORE_FILE_KEY;
import static org.apache.atlas.security.SecurityProperties.SERVER_TRUSTSTORE_PASSWORD_KEY;
import static org.apache.atlas.security.SecurityProperties.TRUSTSTORE_FILE_KEY;
import static org.apache.atlas.security.SecurityProperties.TRUSTSTORE_PASSWORD_KEY;

public class SecurityUtil {
    public static final Logger LOG = LoggerFactory.getLogger(SecurityUtil.class);

    private SecurityUtil() {
        // to block instantiation
    }

    /**
     * Retrieves a password from a configured credential provider or prompts for the password and stores it in the
     * configured credential provider.
     * @param config application configuration
     * @param key the key/alias for the password.
     * @return the password.
     * @throws IOException
     */
    public static String getPassword(org.apache.commons.configuration2.Configuration config, String key) throws IOException {
        return getPassword(config, key, CERT_STORES_CREDENTIAL_PROVIDER_PATH);
    }

    /**
     * Retrieves a password from a configured credential provider or prompts for the password and stores it in the
     * configured credential provider.
     *
     * @param config           application configuration
     * @param key              the key/alias for the password.
     * @param pathPropertyName property of path
     * @return the password.
     * @throws IOException
     */
    public static String getPassword(org.apache.commons.configuration2.Configuration config, String key, String pathPropertyName) throws IOException {
        String password;
        String provider = config.getString(pathPropertyName);

        if (provider != null) {
            LOG.info("Attempting to retrieve password for key {} from {} configured credential provider path {}", key, pathPropertyName, provider);

            Configuration c = new Configuration();

            c.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, provider);

            CredentialProvider                 credentialProvider = CredentialProviderFactory.getProviders(c).get(0);
            CredentialProvider.CredentialEntry entry              = credentialProvider.getCredentialEntry(key);

            if (entry == null) {
                throw new IOException(String.format("No credential entry found for %s. Please create an entry in the configured credential provider", key));
            } else {
                password = String.valueOf(entry.getCredential());
            }
        } else {
            throw new IOException("No credential provider path " + pathPropertyName + " configured for storage of certificate store passwords");
        }

        return password;
    }

    /**
     * Truststore used to verify client certificates for inbound mTLS.
     * Falls back to {@link SecurityProperties#TRUSTSTORE_FILE_KEY} for dual-EKU clusters.
     */
    public static String getServerTruststoreFile(org.apache.commons.configuration2.Configuration config) {
        String serverTruststoreFile = config.getString(SERVER_TRUSTSTORE_FILE_KEY, null);

        if (StringUtils.isNotEmpty(serverTruststoreFile)) {
            return serverTruststoreFile;
        }

        return config.getString(TRUSTSTORE_FILE_KEY, System.getProperty(TRUSTSTORE_FILE_KEY, DEFATULT_TRUSTORE_FILE_LOCATION));
    }

    /**
     * Truststore used for outbound TLS client connections.
     */
    public static String getClientTruststoreFile(org.apache.commons.configuration2.Configuration config) {
        return config.getString(TRUSTSTORE_FILE_KEY, System.getProperty(TRUSTSTORE_FILE_KEY, DEFATULT_TRUSTORE_FILE_LOCATION));
    }

    /**
     * Keystore used to present client identity for outbound mTLS.
     * Falls back to {@link SecurityProperties#KEYSTORE_FILE_KEY} for dual-EKU clusters.
     */
    public static String getClientKeystoreFile(org.apache.commons.configuration2.Configuration config) {
        String clientKeystoreFile = config.getString(CLIENT_KEYSTORE_FILE_KEY, null);

        if (StringUtils.isNotEmpty(clientKeystoreFile)) {
            return clientKeystoreFile;
        }

        return config.getString(KEYSTORE_FILE_KEY, System.getProperty(KEYSTORE_FILE_KEY, DEFAULT_KEYSTORE_FILE_LOCATION));
    }

    public static String getServerTruststorePassword(org.apache.commons.configuration2.Configuration config) throws IOException {
        if (StringUtils.isNotEmpty(config.getString(SERVER_TRUSTSTORE_FILE_KEY, null))) {
            try {
                return getPassword(config, SERVER_TRUSTSTORE_PASSWORD_KEY);
            } catch (IOException e) {
                LOG.debug("Unable to load {}, falling back to {}", SERVER_TRUSTSTORE_PASSWORD_KEY, TRUSTSTORE_PASSWORD_KEY, e);
            }
        }

        return getPassword(config, TRUSTSTORE_PASSWORD_KEY);
    }

    public static String getClientTruststorePassword(org.apache.commons.configuration2.Configuration config) throws IOException {
        return getPassword(config, TRUSTSTORE_PASSWORD_KEY);
    }

    public static String getClientKeystorePassword(org.apache.commons.configuration2.Configuration config) throws IOException {
        if (StringUtils.isNotEmpty(config.getString(CLIENT_KEYSTORE_FILE_KEY, null))) {
            try {
                return getPassword(config, CLIENT_KEYSTORE_PASSWORD_KEY);
            } catch (IOException e) {
                LOG.debug("Unable to load {}, falling back to {}", CLIENT_KEYSTORE_PASSWORD_KEY, KEYSTORE_PASSWORD_KEY, e);
            }
        }

        return getPassword(config, KEYSTORE_PASSWORD_KEY);
    }

    public static boolean isClientKeystoreConfigured(org.apache.commons.configuration2.Configuration config) {
        return StringUtils.isNotEmpty(config.getString(CLIENT_KEYSTORE_FILE_KEY, null))
                || StringUtils.isNotEmpty(config.getString(KEYSTORE_FILE_KEY, null))
                || config.getBoolean(SecurityProperties.CLIENT_AUTH_KEY, false);
    }
}
