/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import com.azure.core.credential.TokenCredential;
import com.azure.security.keyvault.keys.KeyClient;
import com.azure.security.keyvault.keys.KeyClientBuilder;
import com.azure.security.keyvault.keys.cryptography.CryptographyClient;
import com.azure.security.keyvault.keys.cryptography.models.SignResult;
import com.azure.security.keyvault.keys.cryptography.models.SignatureAlgorithm;
import com.azure.security.keyvault.keys.cryptography.models.VerifyResult;
import com.microsoft.sqlserver.testframework.Constants;


/**
 * Regression tests for issue #2957: CEK decryption must be served from
 * {@link SQLServerSymmetricKeyCache} on both the non-enclave AE path and the enclave AE path. Each path should call the
 * underlying CMK provider's {@code decryptColumnEncryptionKey} at most once per unique
 * {@code (serverName, encryptedCEK, keyStoreName)} triple.
 *
 * Pure unit test — no SQL Server, no Key Vault, no network. Lives in package
 * {@code com.microsoft.sqlserver.jdbc} to reach the package-private types
 * ({@link EncryptionKeyInfo}, {@link SQLServerSymmetricKeyCache}, default method
 * {@code ISQLServerEnclaveProvider#processSDPEv1}).
 *
 * Also covers Azure Key Vault metadata path validation before client/cache use, with mocked clients for all Key Vault
 * operations.
 */
public class EnclaveCacheUnitTest {

    private static final String PROVIDER_NAME = "ENCLAVE_CACHE_TEST_PROVIDER";
    private static final String SERVER = "test-server";
    private static final String KEY_PATH = "https://vault/keys/k/v";
    private static final String ALGO = "RSA_OAEP";
    private static final byte[] PLAINTEXT_CEK = new byte[32]; // not the cache key; bytes value is irrelevant

    // Distinct wrapped-CEK bytes per test method so the singleton cache cannot satisfy
    // a lookup from a previously-run test.
    private static final byte[] ENC_CEK_NON_ENCLAVE = {1, 1, 1, 1};
    private static final byte[] ENC_CEK_ENCLAVE = {2, 2, 2, 2};
    private static final byte[] SIGNATURE = {1, 2, 3};
    private static final String UNTRUSTED_PATH = "https://untrusted.invalid/keys/cmk/version";

    private final AtomicInteger decryptCalls = new AtomicInteger();
    private List<String> trustedEndpoints;
    private List<String> originalTrustedEndpoints;

    private final SQLServerColumnEncryptionKeyStoreProvider provider = new SQLServerColumnEncryptionKeyStoreProvider() {
        private String name = PROVIDER_NAME;

        @Override
        public void setName(String n) {
            this.name = n;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public byte[] decryptColumnEncryptionKey(String p, String a, byte[] enc) {
            decryptCalls.incrementAndGet();
            return PLAINTEXT_CEK;
        }

        @Override
        public byte[] encryptColumnEncryptionKey(String p, String a, byte[] cek) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean verifyColumnMasterKeyMetadata(String p, boolean e, byte[] s) {
            return true;
        }
    };

    @BeforeEach
    public void registerProvider() throws ReflectiveOperationException, SQLServerException {
        isolateTrustedEndpoints();
        // Each test starts with a clean global registration. unregister is a no-op if nothing is registered.
        SQLServerConnection.unregisterColumnEncryptionKeyStoreProviders();
        SQLServerConnection
                .registerColumnEncryptionKeyStoreProviders(Collections.singletonMap(PROVIDER_NAME, provider));
        decryptCalls.set(0);
    }

    @AfterEach
    public void unregisterProvider() throws SQLServerException {
        try {
            SQLServerConnection.unregisterColumnEncryptionKeyStoreProviders();
        } finally {
            if (null != originalTrustedEndpoints) {
                trustedEndpoints.clear();
                trustedEndpoints.addAll(originalTrustedEndpoints);
            }
        }
    }

    /**
     * Use deterministic endpoint configuration even when mssql-jdbc.properties replaces the Azure defaults.
     * The teardown restores the exact original entries, including their order and spelling.
     */
    @SuppressWarnings("unchecked")
    private void isolateTrustedEndpoints() throws ReflectiveOperationException {
        Field field = SQLServerColumnEncryptionAzureKeyVaultProvider.class.getDeclaredField("akvTrustedEndpoints");
        field.setAccessible(true);
        trustedEndpoints = (List<String>) field.get(null);
        originalTrustedEndpoints = new ArrayList<>(trustedEndpoints);
        trustedEndpoints.clear();
        trustedEndpoints.addAll(Arrays.asList("vault.azure.net", "vault.azure.cn", "vault.usgovcloudapi.net",
                "vault.microsoftazure.de", "vault.sovcloud-api.fr", "vault.sovcloud-api.de", "managedhsm.azure.net",
                "managedhsm.azure.cn", "managedhsm.usgovcloudapi.net", "managedhsm.microsoftazure.de",
                "managedhsm.sovcloud-api.fr", "managedhsm.sovcloud-api.de"));
    }

    // ----------------------------------------------------------------
    // Non-enclave path
    // ----------------------------------------------------------------

    /**
     * The non-enclave path goes through {@link SQLServerSymmetricKeyCache#getKey} via
     * {@code SQLServerSecurityUtility.decryptSymmetricKey}. N lookups for the same wrapped CEK must call the provider
     * exactly once.
     */
    @Test
    public void nonEnclavePath_hitsCacheAfterFirstLookup() throws Exception {
        SQLServerConnection conn = mock(SQLServerConnection.class);
        when(conn.getTrustedServerNameAE()).thenReturn(SERVER);
        when(conn.getSystemOrGlobalColumnEncryptionKeyStoreProvider(PROVIDER_NAME)).thenReturn(provider);

        EncryptionKeyInfo keyInfo = new EncryptionKeyInfo(ENC_CEK_NON_ENCLAVE, 1, 1, 1, new byte[8], KEY_PATH,
                PROVIDER_NAME, ALGO);

        for (int i = 0; i < 50; i++) {
            SQLServerSymmetricKey k = SQLServerSymmetricKeyCache.getInstance().getKey(keyInfo, conn);
            assertEquals(32, k.getRootKey().length);
        }

        assertEquals(1, decryptCalls.get(),
                "Non-enclave path: provider must be called once for 50 lookups of same CEK");
    }

    // ----------------------------------------------------------------
    // Enclave path
    // ----------------------------------------------------------------

    /**
     * The enclave path runs through {@link ISQLServerEnclaveProvider#processSDPEv1}. Before issue #2957's fix to
     * "Site 4", every call invoked {@code provider.decryptColumnEncryptionKey} directly with no cache, so N invocations
     * produced ~N+1 provider calls. After the fix, both the enclave CEK lookup and the parameter CEK lookup share
     * {@link SQLServerSymmetricKeyCache}, so a single provider call satisfies all N invocations.
     */
    @Test
    public void enclavePath_hitsCacheAfterFirstLookup() throws Exception {
        final int iterations = 25;
        for (int i = 0; i < iterations; i++) {
            invokeProcessSDPEv1OnceWithOneEnclaveCek();
        }

        assertEquals(1, decryptCalls.get(), "Enclave path: provider must be called once for " + iterations
                + " enclave-query invocations of same CEK");
    }

    /**
     * Drives a single {@code processSDPEv1} call with a fabricated {@code sp_describe_parameter_encryption} result set
     * that describes one encrypted parameter whose CEK is required by the enclave.
     */
    private void invokeProcessSDPEv1OnceWithOneEnclaveCek() throws Exception {
        SQLServerConnection conn = mock(SQLServerConnection.class);
        when(conn.getTrustedServerNameAE()).thenReturn(SERVER);
        when(conn.getSystemOrGlobalColumnEncryptionKeyStoreProvider(PROVIDER_NAME)).thenReturn(provider);
        when(conn.getServerColumnEncryptionVersion()).thenReturn(ColumnEncryptionVersion.AE_V2);

        SQLServerStatement sqlStmt = mock(SQLServerStatement.class);
        when(sqlStmt.hasColumnEncryptionKeyStoreProvidersRegistered()).thenReturn(false);

        SQLServerPreparedStatement prepStmt = mock(SQLServerPreparedStatement.class);

        // ---- ResultSet #1: one CEK row, requested-by-enclave = true ----
        ResultSet rs1 = mock(ResultSet.class);
        when(rs1.next()).thenReturn(true, false);
        when(rs1.getInt(DescribeParameterEncryptionResultSet1.KEYORDINAL.value())).thenReturn(0);
        when(rs1.getString(DescribeParameterEncryptionResultSet1.PROVIDERNAME.value())).thenReturn(PROVIDER_NAME);
        when(rs1.getString(DescribeParameterEncryptionResultSet1.KEYENCRYPTIONALGORITHM.value())).thenReturn(ALGO);
        when(rs1.getString(DescribeParameterEncryptionResultSet1.KEYPATH.value())).thenReturn(KEY_PATH);
        when(rs1.getInt(DescribeParameterEncryptionResultSet1.DBID.value())).thenReturn(1);
        when(rs1.getBytes(DescribeParameterEncryptionResultSet1.KEYMDVERSION.value())).thenReturn(new byte[8]);
        when(rs1.getInt(DescribeParameterEncryptionResultSet1.KEYID.value())).thenReturn(1);
        when(rs1.getInt(DescribeParameterEncryptionResultSet1.KEYVERSION.value())).thenReturn(1);
        when(rs1.getBytes(DescribeParameterEncryptionResultSet1.ENCRYPTEDKEY.value())).thenReturn(ENC_CEK_ENCLAVE);
        when(rs1.getBoolean(DescribeParameterEncryptionResultSet1.ISREQUESTEDBYENCLAVE.value())).thenReturn(true);
        when(rs1.getBytes(DescribeParameterEncryptionResultSet1.ENCLAVECMKSIGNATURE.value())).thenReturn(new byte[64]);

        // ---- ResultSet #2: parameter -> CEK ordinal mapping ----
        ResultSet rs2 = mock(ResultSet.class);
        when(rs2.next()).thenReturn(true, false);
        when(rs2.getString(DescribeParameterEncryptionResultSet2.PARAMETERNAME.value())).thenReturn("@p0");
        when(rs2.getInt(DescribeParameterEncryptionResultSet2.COLUMNENCRYPTIONKEYORDINAL.value())).thenReturn(0);
        when(rs2.getInt(DescribeParameterEncryptionResultSet2.COLUMNENCRYPTIONTYPE.value()))
                .thenReturn((int) SQLServerEncryptionType.RANDOMIZED.value);
        when(rs2.getInt(DescribeParameterEncryptionResultSet2.COLUMNENCRYPTIONALGORITHM.value()))
                .thenReturn(TDS.AEAD_AES_256_CBC_HMAC_SHA256);
        when(rs2.getInt(DescribeParameterEncryptionResultSet2.NORMALIZATIONRULEVERSION.value())).thenReturn(1);

        when(prepStmt.getMoreResults()).thenReturn(true);
        when(prepStmt.getResultSet()).thenReturn(rs2);

        Parameter param = new Parameter(false);
        Parameter[] params = {param};
        ArrayList<String> paramNames = new ArrayList<>();
        paramNames.add("@p0");
        ArrayList<byte[]> enclaveCEKs = new ArrayList<>();

        // Any concrete enclave provider works; processSDPEv1 is a default method on the interface.
        ISQLServerEnclaveProvider ep = new SQLServerNoneEnclaveProvider();
        ep.processSDPEv1("SELECT 1", "@p0 int", params, paramNames, conn, sqlStmt, prepStmt, rs1, enclaveCEKs);

        assertEquals(1, enclaveCEKs.size(), "expected one enclave CEK entry per call");
    }

    /**
     * All provider authentication modes must reject untrusted metadata paths before using cached clients or credentials.
     */
    @SuppressWarnings("deprecation")
    @ParameterizedTest
    @ValueSource(strings = {UNTRUSTED_PATH, "https://127.0.0.1:18443/keys/cmk/version",
            "https://notvault.azure.net/keys/cmk/version", "https://notmanagedhsm.azure.net/keys/cmk/version",
            "https://example.vault.azure.net.invalid/keys/cmk/version", "/keys/cmk/version"})
    void metadataRejectsUntrustedPathsBeforeUsingClients(String path) throws Exception {
        TokenCredential credential = mock(TokenCredential.class);
        SQLServerKeyVaultAuthenticationCallback callback = mock(SQLServerKeyVaultAuthenticationCallback.class);
        SQLServerColumnEncryptionAzureKeyVaultProvider[] providers = {
                new SQLServerColumnEncryptionAzureKeyVaultProvider(credential),
                new SQLServerColumnEncryptionAzureKeyVaultProvider("test-client-id", "test-client-key"),
                new SQLServerColumnEncryptionAzureKeyVaultProvider(callback)};
        String expected = MessageFormat.format(SQLServerException.getErrString("R_AKVMasterKeyPathInvalid"), path);

        for (SQLServerColumnEncryptionAzureKeyVaultProvider provider : providers) {
            CryptographyClient client = cacheClient(provider, path);
            assertEquals(expected, assertThrows(SQLServerException.class,
                    () -> provider.verifyColumnMasterKeyMetadata(path, true, SIGNATURE)).getMessage());
            assertEquals(expected,
                    assertThrows(SQLServerException.class, () -> provider.signColumnMasterKeyMetadata(path, true))
                            .getMessage());
            verifyNoInteractions(client, credential, callback);
        }
    }

    /**
     * Endpoint validation must retain the existing null, empty and whitespace-only metadata path errors.
     */
    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {" ", "\t"})
    void metadataPreservesEmptyPathErrors(String path) throws Exception {
        TokenCredential credential = mock(TokenCredential.class);
        SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                credential);
        String expected = SQLServerException.getErrString("R_InvalidMasterKeyDetails");

        assertEquals(expected, assertThrows(SQLServerException.class,
                () -> provider.verifyColumnMasterKeyMetadata(path, true, SIGNATURE)).getMessage());
        assertEquals(expected,
                assertThrows(SQLServerException.class, () -> provider.signColumnMasterKeyMetadata(path, true))
                        .getMessage());
        verifyNoInteractions(credential);
    }

    /**
     * Malformed metadata URIs must fail URL validation rather than reach Key Vault signing or verification.
     */
    @Test
    void metadataRejectsMalformedUrisBeforeUsingClients() throws Exception {
        SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                mock(TokenCredential.class));
        String path = "https://invalid host/keys/cmk/version";
        CryptographyClient client = cacheClient(provider, path);
        String expected = MessageFormat.format(SQLServerException.getErrString("R_URLInvalid"), path);

        assertEquals(expected, assertThrows(SQLServerException.class,
                () -> provider.verifyColumnMasterKeyMetadata(path, true, SIGNATURE)).getMessage());
        assertEquals(expected,
                assertThrows(SQLServerException.class, () -> provider.signColumnMasterKeyMetadata(path, true))
                        .getMessage());
        verifyNoInteractions(client);
    }

    /**
     * A previously cached verification result must not bypass validation of the current metadata path.
     */
    @SuppressWarnings("unchecked")
    @Test
    void metadataCacheCannotBypassPathValidation() throws Exception {
        SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                mock(TokenCredential.class));
        CryptographyClient client = cacheClient(provider, UNTRUSTED_PATH);
        Field field = SQLServerColumnEncryptionAzureKeyVaultProvider.class
                .getDeclaredField("cmkMetadataSignatureVerificationCache");
        field.setAccessible(true);
        SimpleTtlCache<CMKMetadataSignatureInfo, Boolean> cache = (SimpleTtlCache<CMKMetadataSignatureInfo, Boolean>) field
                .get(provider);
        cache.put(new CMKMetadataSignatureInfo(UNTRUSTED_PATH, true, SIGNATURE), true);

        assertEquals(MessageFormat.format(SQLServerException.getErrString("R_AKVMasterKeyPathInvalid"), UNTRUSTED_PATH),
                assertThrows(SQLServerException.class,
                        () -> provider.verifyColumnMasterKeyMetadata(UNTRUSTED_PATH, true, SIGNATURE)).getMessage());
        verifyNoInteractions(client);
    }

    /**
     * The shared endpoint validator must reject partial DNS labels for CEK encryption and decryption as well.
     */
    @ParameterizedTest
    @ValueSource(strings = {"https://notvault.azure.net/keys/cmk/version",
            "https://notmanagedhsm.azure.net/keys/cmk/version"})
    void encryptionAndDecryptionRejectPartialEndpointLabels(String path) throws Exception {
        TokenCredential credential = mock(TokenCredential.class);
        SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                credential);
        String expected = MessageFormat.format(SQLServerException.getErrString("R_AKVMasterKeyPathInvalid"), path);

        assertEquals(expected, assertThrows(SQLServerException.class,
                () -> provider.encryptColumnEncryptionKey(path, "RSA_OAEP", null)).getMessage());
        assertEquals(expected, assertThrows(SQLServerException.class,
                () -> provider.decryptColumnEncryptionKey(path, "RSA_OAEP", null)).getMessage());
        verifyNoInteractions(credential);
    }

    /**
     * Custom endpoint entries support case-insensitive and leading-dot forms without accepting partial DNS labels.
     * Restore the shared endpoint list after each invocation.
     */
    @SuppressWarnings("unchecked")
    @ParameterizedTest
    @ValueSource(strings = {"metadata-test.invalid", ".metadata-test.invalid", "METADATA-TEST.INVALID"})
    void customEndpointEntriesPreserveLabelBoundaries(String endpoint) throws Exception {
        Field field = SQLServerColumnEncryptionAzureKeyVaultProvider.class.getDeclaredField("akvTrustedEndpoints");
        field.setAccessible(true);
        List<String> endpoints = (List<String>) field.get(null);
        endpoints.add(endpoint);
        try {
            SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                    mock(TokenCredential.class));
            String trusted = "https://test.metadata-test.invalid/keys/cmk/version";
            cacheClient(provider, trusted);
            assertArrayEquals(SIGNATURE, provider.signColumnMasterKeyMetadata(trusted, true));
            assertTrue(provider.verifyColumnMasterKeyMetadata(trusted, true, SIGNATURE));

            assertUntrustedMetadataPath(provider, "https://notmetadata-test.invalid/keys/cmk/version");
            if (endpoint.startsWith(".")) {
                assertUntrustedMetadataPath(provider, "https://metadata-test.invalid/keys/cmk/version");
            }
        } finally {
            endpoints.remove(endpoint);
        }
    }

    /**
     * A trusted host still requires a key name, including when a client has already been cached for that URL.
     */
    @ParameterizedTest
    @ValueSource(strings = {"https://test.vault.azure.net", "https://test.vault.azure.net/",
            "https://test.vault.azure.net/keys", "https://test.vault.azure.net/keys/",
            "https://test.vault.azure.net/keys//version", "https://test.vault.azure.net/notkeys/cmk",
            "https://test.vault.azure.net/keys/cmk/version/extra"})
    void metadataRejectsIncompleteKeyPaths(String path) throws Exception {
        SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                mock(TokenCredential.class));
        // First exercise a cache miss, then ensure cached clients do not bypass path validation.
        try (MockedConstruction<KeyClientBuilder> builders = mockConstruction(KeyClientBuilder.class)) {
            String expected = MessageFormat.format(SQLServerException.getErrString("R_AKVMasterKeyPathInvalid"), path);
            assertEquals(expected,
                    assertThrows(SQLServerException.class, () -> provider.signColumnMasterKeyMetadata(path, true))
                            .getMessage());
            assertEquals(expected, assertThrows(SQLServerException.class,
                    () -> provider.verifyColumnMasterKeyMetadata(path, true, SIGNATURE)).getMessage());
            assertTrue(builders.constructed().isEmpty());
        }
        assertUntrustedMetadataPath(provider, path);
    }

    /**
     * Cache misses use the validated host, explicit port and key identity without copying user information.
     * Both versioned and versionless key paths remain supported.
     */
    @ParameterizedTest
    @CsvSource({"test.vault.azure.net,https://test.vault.azure.net,/keys/cmk/version,version",
            "user@test.vault.azure.net:8443,https://test.vault.azure.net:8443,/keys/cmk/version,version",
            "test.vault.azure.net,https://test.vault.azure.net,/keys/cmk,cmk",
            "test.vault.azure.net,https://test.vault.azure.net,/KEYS/cmk/version,version",
            "test.vault.azure.net,https://test.vault.azure.net,/KeYs/cmk,cmk"})
    void metadataCacheMissUsesValidatedVaultHostAndPort(String authority, String expectedVaultUrl, String keyPath,
            String missingKey) throws Exception {
        TokenCredential credential = mock(TokenCredential.class);
        SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                credential);
        KeyClient keyClient = mock(KeyClient.class);
        String path = "https://" + authority + keyPath;

        try (MockedConstruction<KeyClientBuilder> builders = mockConstruction(KeyClientBuilder.class,
                withSettings().defaultAnswer(RETURNS_SELF),
                (builder, context) -> when(builder.buildClient()).thenReturn(keyClient))) {
            SQLServerException error = assertThrows(SQLServerException.class,
                    () -> provider.signColumnMasterKeyMetadata(path, true));

            assertEquals(MessageFormat.format(SQLServerException.getErrString("R_AKVKeyNotFound"), missingKey),
                    error.getMessage());
            assertEquals(1, builders.constructed().size());
            verify(builders.constructed().get(0)).vaultUrl(expectedVaultUrl);
            if ("version".equals(missingKey)) {
                verify(keyClient).getKey("cmk", "version");
            } else {
                verify(keyClient).getKey("cmk");
            }
        }
    }

    /**
     * The keys collection segment is case-insensitive for metadata and CEK operations. Preserve the supplied key name
     * and version rather than normalizing the complete identifier.
     */
    @ParameterizedTest
    @ValueSource(strings = {"KEYS", "KeYs"})
    void mixedCaseKeyCollectionRemainsSupported(String collection) throws Exception {
        TokenCredential credential = mock(TokenCredential.class);
        SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                credential);
        String path = "https://test.vault.azure.net/" + collection + "/Cmk/Version";
        CryptographyClient client = cacheClient(provider, path);

        assertArrayEquals(SIGNATURE, provider.signColumnMasterKeyMetadata(path, true));
        assertTrue(provider.verifyColumnMasterKeyMetadata(path, true, SIGNATURE));
        assertEquals(SQLServerException.getErrString("R_NullColumnEncryptionKey"),
                assertThrows(SQLServerException.class,
                        () -> provider.encryptColumnEncryptionKey(path, "RSA_OAEP", null)).getMessage());
        assertEquals(SQLServerException.getErrString("R_NullEncryptedColumnEncryptionKey"),
                assertThrows(SQLServerException.class,
                        () -> provider.decryptColumnEncryptionKey(path, "RSA_OAEP", null)).getMessage());
        verify(client, times(2)).sign(eq(SignatureAlgorithm.RS256), any(byte[].class));
        verify(client).verify(eq(SignatureAlgorithm.RS256), any(byte[].class), eq(SIGNATURE));
        verifyNoInteractions(credential);
    }

    private static void assertUntrustedMetadataPath(SQLServerColumnEncryptionAzureKeyVaultProvider provider,
            String path) throws Exception {
        CryptographyClient client = cacheClient(provider, path);
        String expected = MessageFormat.format(SQLServerException.getErrString("R_AKVMasterKeyPathInvalid"), path);
        assertEquals(expected,
                assertThrows(SQLServerException.class, () -> provider.signColumnMasterKeyMetadata(path, true))
                        .getMessage());
        assertEquals(expected, assertThrows(SQLServerException.class,
                () -> provider.verifyColumnMasterKeyMetadata(path, true, SIGNATURE)).getMessage());
        verifyNoInteractions(client);
    }

    /**
     * Trusted Azure cloud and Managed HSM paths must still sign and verify; repeated verification must reuse its cache.
     */
    @ParameterizedTest
    @ValueSource(strings = {"vault.azure.net", "vault.azure.cn", "vault.usgovcloudapi.net", "vault.microsoftazure.de",
            "vault.sovcloud-api.fr", "vault.sovcloud-api.de", "managedhsm.azure.net", "managedhsm.azure.cn",
            "managedhsm.usgovcloudapi.net", "managedhsm.microsoftazure.de", "managedhsm.sovcloud-api.fr",
            "managedhsm.sovcloud-api.de", "VAULT.AZURE.NET"})
    void trustedMetadataStillSignsVerifiesAndCaches(String endpoint) throws Exception {
        SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                mock(TokenCredential.class));
        String path = "https://test." + endpoint + "/keys/cmk/version";
        CryptographyClient client = cacheClient(provider, path);

        assertArrayEquals(SIGNATURE, provider.signColumnMasterKeyMetadata(path, true));
        assertTrue(provider.verifyColumnMasterKeyMetadata(path, true, SIGNATURE));
        assertTrue(provider.verifyColumnMasterKeyMetadata(path, true, SIGNATURE));
        verify(client, times(2)).sign(eq(SignatureAlgorithm.RS256), any(byte[].class));
        verify(client).verify(eq(SignatureAlgorithm.RS256), any(byte[].class), eq(SIGNATURE));
    }

    /**
     * Disabled enclave computations must retain their early return without validating paths or requesting tokens.
     */
    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {UNTRUSTED_PATH})
    void disabledEnclaveDoesNotUseCredentials(String path) throws Exception {
        TokenCredential credential = mock(TokenCredential.class);
        SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                credential);

        assertFalse(provider.verifyColumnMasterKeyMetadata(path, false, null));
        assertNull(provider.signColumnMasterKeyMetadata(path, false));
        verifyNoInteractions(credential);
    }

    /**
     * Exercise server-returned enclave metadata through the real SDPE processing path. An untrusted CMK path must be
     * rejected before Key Vault operations or enclave CEK construction.
     */
    @Test
    void enclaveMetadataRejectsUntrustedPathBeforeKeyOperations() throws Exception {
        TokenCredential credential = mock(TokenCredential.class);
        SQLServerColumnEncryptionAzureKeyVaultProvider provider = new SQLServerColumnEncryptionAzureKeyVaultProvider(
                credential);
        CryptographyClient client = cacheClient(provider, UNTRUSTED_PATH);
        SQLServerConnection connection = mock(SQLServerConnection.class);
        when(connection.getServerColumnEncryptionVersion()).thenReturn(ColumnEncryptionVersion.AE_V2);
        when(connection.getTrustedServerNameAE()).thenReturn("akv-metadata-test-server");
        when(connection.getSystemOrGlobalColumnEncryptionKeyStoreProvider(provider.getName())).thenReturn(provider);
        SQLServerPreparedStatement statement = mock(SQLServerPreparedStatement.class);
        ResultSet metadata = mock(ResultSet.class);
        when(metadata.next()).thenReturn(true, false);
        when(metadata.getString(DescribeParameterEncryptionResultSet1.PROVIDERNAME.value()))
                .thenReturn(provider.getName());
        when(metadata.getString(DescribeParameterEncryptionResultSet1.KEYPATH.value())).thenReturn(UNTRUSTED_PATH);
        when(metadata.getString(DescribeParameterEncryptionResultSet1.KEYENCRYPTIONALGORITHM.value()))
                .thenReturn("RSA_OAEP");
        when(metadata.getBytes(DescribeParameterEncryptionResultSet1.ENCRYPTEDKEY.value())).thenReturn(new byte[32]);
        when(metadata.getBytes(DescribeParameterEncryptionResultSet1.KEYMDVERSION.value())).thenReturn(new byte[8]);
        when(metadata.getBoolean(DescribeParameterEncryptionResultSet1.ISREQUESTEDBYENCLAVE.value())).thenReturn(true);
        when(metadata.getBytes(DescribeParameterEncryptionResultSet1.ENCLAVECMKSIGNATURE.value()))
                .thenReturn(SIGNATURE);
        ArrayList<byte[]> enclaveKeys = new ArrayList<>();

        SQLServerException error = assertThrows(SQLServerException.class,
                () -> new SQLServerNoneEnclaveProvider().processSDPEv1("SELECT ?", "@p0 int", new Parameter[0],
                        new ArrayList<>(), connection, null, statement, metadata, enclaveKeys));

        assertEquals(MessageFormat.format(SQLServerException.getErrString("R_AKVMasterKeyPathInvalid"), UNTRUSTED_PATH),
                error.getMessage());
        assertTrue(enclaveKeys.isEmpty());
        verifyNoInteractions(client, credential);
    }

    /**
     * Seeds a provider's client cache with deterministic signing and verification results. This avoids network access
     * even if path validation regresses, while allowing tests to assert that rejected paths never use the client.
     *
     * @param provider
     *        provider whose private client cache is populated.
     * @param path
     *        key URL associated with the mock client.
     * @return the mock client for interaction assertions.
     * @throws ReflectiveOperationException
     *         if the provider's client cache cannot be accessed.
     */
    @SuppressWarnings("unchecked")
    private static CryptographyClient cacheClient(SQLServerColumnEncryptionAzureKeyVaultProvider provider,
            String path) throws ReflectiveOperationException {
        CryptographyClient client = mock(CryptographyClient.class);
        SignResult signed = mock(SignResult.class);
        when(signed.getSignature()).thenReturn(SIGNATURE);
        when(client.sign(eq(SignatureAlgorithm.RS256), any(byte[].class))).thenReturn(signed);
        VerifyResult verified = mock(VerifyResult.class);
        when(verified.isValid()).thenReturn(true);
        when(client.verify(eq(SignatureAlgorithm.RS256), any(byte[].class), any(byte[].class))).thenReturn(verified);

        Field field = SQLServerColumnEncryptionAzureKeyVaultProvider.class
                .getDeclaredField("cachedCryptographyClients");
        field.setAccessible(true);
        ((Map<String, CryptographyClient>) field.get(provider)).put(path, client);
        return client;
    }

    // ----------------------------------------------------------------
    // Manual performance test (requires external Azure SQL + AKV setup)
    // ----------------------------------------------------------------

    // Fill in connection details for your test environment:
    // - Azure SQL with VBS enclave enabled (DC-series or GP_S with enclave config)
    // - AKV key for CMK, app registration with KeyVault Crypto User role
    // - Table: dbo.TestEnclave (Id INT PK, SSN NVARCHAR(50) COLLATE Latin1_General_BIN2, Salary INT)
    //   with SSN and Salary encrypted (Randomized, AEAD_AES_256_CBC_HMAC_SHA_256)
    private static final String PERF_TEST_CONNECTION_URL = "jdbc:sqlserver://<your-server>.database.windows.net;"
            + "database=<your-database>;"
            + "user=<your-user>;"
            + "password=<your-password>;"
            + "columnEncryptionSetting=Enabled;"
            + "enclaveAttestationProtocol=NONE;"
            + "keyStoreAuthentication=KeyVaultClientSecret;"
            + "keyStorePrincipalId=<your-app-client-id>;"
            + "keyStoreSecret=<your-app-client-secret>;"
            + "encrypt=true;"
            + "trustServerCertificate=true;";

    /**
     * Performance test for enclave CEK cache fix (issue #2957).
     *
     * Validates that enclave queries reuse cached CEKs on subsequent executions instead of
     * re-fetching from Azure Key Vault on every call. With the fix, Run 1+ should be ~5x
     * faster than Run 0 (cache hit vs. cold AKV fetch).
     *
     * Expected results:
     *   With fix:    Run 0 ~1500-2000ms (cold AKV fetch), Run 1+ ~400ms (cache hit)
     *   Without fix: ALL runs ~2000ms (CEK refetched every time)
     */
    @Disabled("Manual performance test — requires external Azure SQL + AKV setup")
    @Tag(Constants.reqExternalSetup)
    @Test
    public void testEnclaveCekCachePerformance() throws Exception {
        System.out.println("Connecting...");
        try (Connection conn = DriverManager.getConnection(PERF_TEST_CONNECTION_URL)) {
            System.out.println("Connected! Server: " + conn.getMetaData().getDatabaseProductVersion());

            // --- Insert test data ---
            System.out.println("\n--- Inserting test data ---");
            try (PreparedStatement ps = conn.prepareStatement(
                    "IF NOT EXISTS (SELECT 1 FROM dbo.TestEnclave WHERE Id=?) "
                            + "INSERT INTO dbo.TestEnclave (Id, SSN, Salary) VALUES (?, ?, ?)")) {
                int[][] data = {{1, 85000}, {2, 92000}, {3, 75000}};
                String[] ssns = {"123-45-6789", "987-65-4321", "111-22-3333"};
                for (int i = 0; i < 3; i++) {
                    ps.setInt(1, data[i][0]);
                    ps.setInt(2, data[i][0]);
                    ps.setNString(3, ssns[i]);
                    ps.setInt(4, data[i][1]);
                    ps.executeUpdate();
                }
            }
            System.out.println("Data inserted.");

            // --- Enclave query: LIKE on randomized column (requires enclave) ---
            System.out.println("\n--- Enclave query timing (LIKE on randomized SSN) ---");
            System.out.println("  With fix: Run 0 ~1500-2000ms (cold AKV fetch), Run 1+ ~400ms (cache hit)");
            System.out.println("  Without fix: ALL runs ~2000ms (CEK refetched every time)");
            String sql = "SELECT * FROM dbo.TestEnclave WHERE SSN LIKE ?";

            for (int i = 0; i < 10; i++) {
                long start = System.nanoTime();
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    ps.setNString(1, "%45%");
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            // consume results
                        }
                    }
                }
                long ms = (System.nanoTime() - start) / 1_000_000;
                System.out.println("  Run " + i + ": " + ms + " ms");
            }

            // --- Non-enclave query for baseline comparison ---
            System.out.println("\n--- Non-enclave equality query timing (baseline) ---");
            String eqSql = "SELECT * FROM dbo.TestEnclave WHERE Id = ?";
            for (int i = 0; i < 5; i++) {
                long start = System.nanoTime();
                try (PreparedStatement ps = conn.prepareStatement(eqSql)) {
                    ps.setInt(1, 1);
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            // consume
                        }
                    }
                }
                long ms = (System.nanoTime() - start) / 1_000_000;
                System.out.println("  Run " + i + ": " + ms + " ms");
            }
        }
        System.out.println("\nDone.");
    }
}
