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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.sql.ResultSet;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import com.azure.core.credential.TokenCredential;
import com.azure.security.keyvault.keys.cryptography.CryptographyClient;
import com.azure.security.keyvault.keys.cryptography.models.SignResult;
import com.azure.security.keyvault.keys.cryptography.models.SignatureAlgorithm;
import com.azure.security.keyvault.keys.cryptography.models.VerifyResult;


class AzureKeyVaultMetadataTest {
    private static final byte[] SIGNATURE = {1, 2, 3};
    private static final String UNTRUSTED_PATH = "https://untrusted.invalid/keys/cmk/version";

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

            String untrusted = "https://notmetadata-test.invalid/keys/cmk/version";
            CryptographyClient client = cacheClient(provider, untrusted);
            String expected = MessageFormat.format(SQLServerException.getErrString("R_AKVMasterKeyPathInvalid"),
                    untrusted);
            assertEquals(expected,
                    assertThrows(SQLServerException.class, () -> provider.signColumnMasterKeyMetadata(untrusted, true))
                            .getMessage());
            assertEquals(expected, assertThrows(SQLServerException.class,
                    () -> provider.verifyColumnMasterKeyMetadata(untrusted, true, SIGNATURE)).getMessage());
            verifyNoInteractions(client);
        } finally {
            endpoints.remove(endpoint);
        }
    }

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

    @SuppressWarnings("unchecked")
    private static CryptographyClient cacheClient(SQLServerColumnEncryptionAzureKeyVaultProvider provider,
            String path) throws Exception {
        CryptographyClient client = mock(CryptographyClient.class);
        SignResult signed = mock(SignResult.class);
        when(signed.getSignature()).thenReturn(SIGNATURE);
        when(client.sign(eq(SignatureAlgorithm.RS256), any(byte[].class))).thenReturn(signed);
        VerifyResult verified = mock(VerifyResult.class);
        when(verified.isValid()).thenReturn(true);
        when(client.verify(eq(SignatureAlgorithm.RS256), any(byte[].class), any(byte[].class))).thenReturn(verified);

        // A cached test client prevents network access even if path validation regresses.
        Field field = SQLServerColumnEncryptionAzureKeyVaultProvider.class
                .getDeclaredField("cachedCryptographyClients");
        field.setAccessible(true);
        ((Map<String, CryptographyClient>) field.get(provider)).put(path, client);
        return client;
    }
}
