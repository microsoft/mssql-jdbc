/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPublicKey;
import java.security.interfaces.RSAPublicKey;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PSSParameterSpec;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;


/**
 * Exercises VBS report validation using signed reports generated locally, without an enclave server.
 */
class VSMAttestationResponseTest {
    private static final String ATTESTATION_URL = "https://vsm-retry-test.attest.azure.net";
    private static final String SERVER = "vsm-retry-test-server";
    private static final String SQL = "SELECT ?";
    private static final byte[] OWNER_ID = {0x10, 0x20, 0x30, 0x40, 0x41, 0x31, 0x21, 0x11, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00};
    private static final byte[] AUTHOR_ID = {0x04, 0x37, (byte) 0xCA, (byte) 0xE2, 0x53, 0x7D, (byte) 0x8B,
            (byte) 0x9B, 0x07, 0x76, (byte) 0xB6, 0x1B, 0x11, (byte) 0xE6, (byte) 0xCE, (byte) 0xD3, (byte) 0xD2, 0x32,
            (byte) 0xE9, 0x30, (byte) 0x8F, 0x60, (byte) 0xE2, 0x1A, (byte) 0xDA, (byte) 0xB2, (byte) 0xFD, (byte) 0x91,
            (byte) 0xE3, (byte) 0xDA, (byte) 0x95, (byte) 0x98};
    private static final byte[] FAMILY_ID = {(byte) 0xFE, (byte) 0xFE, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
    private static final byte[] IMAGE_ID = {0x19, 0x17, 0x12, 0x00, 0x01, 0x05, 0x20, 0x13, 0x00, 0x05, 0x14, 0x03,
            0x12, 0x01, 0x22, 0x05};
    private static final byte[] ENCLAVE_PUBLIC_KEY = {1, 2, 3, 4};
    private static KeyPair signingKeyPair;
    private static byte[] healthCertificate;
    private static ConcurrentHashMap<String, X509CertificateEntry> certificateCache;
    private static X509CertificateEntry previousCertificateEntry;

    @BeforeAll
    @SuppressWarnings("unchecked")
    static void createSigningCertificate() throws Exception {
        KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
        keyPairGenerator.initialize(2048);
        signingKeyPair = keyPairGenerator.generateKeyPair();

        Instant now = Instant.now();
        X500Name subject = new X500Name("CN=VSM Attestation Response Test");
        healthCertificate = new JcaX509CertificateConverter()
                .getCertificate(new JcaX509v3CertificateBuilder(subject, BigInteger.ONE,
                        Date.from(now.minusSeconds(60)), Date.from(now.plusSeconds(3600)), subject,
                        signingKeyPair.getPublic())
                        .build(new JcaContentSignerBuilder("SHA256withRSA").build(signingKeyPair.getPrivate())))
                .getEncoded();
        certificateCache = (ConcurrentHashMap<String, X509CertificateEntry>) field(SQLServerVSMEnclaveProvider.class,
                "certificateCache").get(null);
        previousCertificateEntry = certificateCache.put(ATTESTATION_URL,
                new X509CertificateEntry(healthCertificate));
    }

    @AfterAll
    static void restoreCertificateCache() {
        if (null != certificateCache) {
            if (null == previousCertificateEntry) {
                certificateCache.remove(ATTESTATION_URL);
            } else {
                certificateCache.put(ATTESTATION_URL, previousCertificateEntry);
            }
        }
    }

    @Test
    // The full validator must accept an authentic, correctly bound SQL Server enclave report.
    void genuineReportPassesFullSignatureAndPolicyValidation() throws Exception {
        VSMAttestationResponse response = new VSMAttestationResponse(createResponse(224, -1, 1, 0));

        assertDoesNotThrow(response::validateStatementSignature);
    }

    @Test
    // The captured production report verifies the wire-layout offsets independently of this test's report builder.
    void capturedSqlServerReportPassesFullSignatureAndPolicyValidation() throws Exception {
        VSMAttestationResponse response = new VSMAttestationResponse(EnclavePackageTest.getHealthReportCertificate());

        assertDoesNotThrow(response::validateStatementSignature);
    }

    @Test
    // Each pinned identity field must be checked after signature and key-binding verification.
    void signedReportWithForeignIdentityFieldsIsRejectedByFullValidator() throws Exception {
        int[] identityFieldOffsets = {VSMAttestationResponse.OWNER_ID_OFFSET, VSMAttestationResponse.AUTHOR_ID_OFFSET,
                VSMAttestationResponse.FAMILY_ID_OFFSET, VSMAttestationResponse.IMAGE_ID_OFFSET};
        for (int offset : identityFieldOffsets) {
            VSMAttestationResponse response = new VSMAttestationResponse(createResponse(224, offset, 1, 0));
            assertRejected(response, "R_InvalidEnclavePolicy");
        }
    }

    @Test
    // HGS reports below the minimum platform version must not establish an enclave session.
    void signedReportWithPlatformVersionBelowMinimumIsRejected() throws Exception {
        VSMAttestationResponse response = new VSMAttestationResponse(createResponse(224, -1, 0, 0));

        assertRejected(response, "R_InvalidEnclavePolicy");
    }

    @Test
    // A report from a debuggable enclave is rejected even when its identity otherwise matches.
    void signedReportFromDebuggableEnclaveIsRejected() throws Exception {
        VSMAttestationResponse response = new VSMAttestationResponse(createResponse(224, -1, 1, 1));

        assertRejected(response, "R_EnclaveDebuggable");
    }

    @Test
    // The declared report length must include the complete identity and stay within signed bytes.
    void reportSizeMustCoverIdentityAndNotExceedSignedStatement() throws Exception {
        VSMAttestationResponse shortReport = new VSMAttestationResponse(createResponse(223, -1, 1, 0));
        VSMAttestationResponse oversizedReport = new VSMAttestationResponse(createResponse(225, -1, 1, 0));

        assertRejected(shortReport, "R_EnclavePackageLengthError");
        assertRejected(oversizedReport, "R_EnclavePackageLengthError");
    }

    @Test
    // Package framing is not covered by the report signature, so its declared size must match the actual package.
    void mismatchedPackageSizeIsRejected() throws Exception {
        byte[] responseBytes = createResponse(224, -1, 1, 0);
        int packageOffset = 16 + ENCLAVE_PUBLIC_KEY.length + healthCertificate.length;
        int packageSize = ByteBuffer.wrap(responseBytes).order(ByteOrder.LITTLE_ENDIAN).getInt(packageOffset);
        ByteBuffer.wrap(responseBytes).order(ByteOrder.LITTLE_ENDIAN).putInt(packageOffset, packageSize - 1);
        VSMAttestationResponse response = new VSMAttestationResponse(responseBytes);

        assertRejected(response, "R_EnclavePackageLengthError");
    }

    @Test
    // A truncated package header must fail with the driver's parse error rather than BufferUnderflowException.
    void truncatedPackageHeaderIsRejected() throws Exception {
        VSMAttestationResponse response = new VSMAttestationResponse(createResponse(224, -1, 1, 0));
        field(VSMAttestationResponse.class, "enclaveReportPackage").set(response, new byte[23]);

        assertRejected(response, "R_EnclavePackageLengthError");
    }

    @Test
    // Both fixed headers must be present before the parser reads their fields.
    void truncatedResponseHeadersAreRejected() {
        byte[] response = EnclavePackageTest.getHealthReportCertificate();
        int sessionOffset = sessionInfoOffset(response);

        assertInvalidResponseLength(Arrays.copyOf(response, 15));
        assertInvalidResponseLength(Arrays.copyOf(response, sessionOffset + 19));
    }

    @Test
    // Declared field sizes must fit in the response before the parser allocates arrays.
    void invalidResponseFieldLengthsAreRejected() {
        byte[] response = EnclavePackageTest.getHealthReportCertificate();
        int sessionOffset = sessionInfoOffset(response);
        int[] lengthOffsets = {4, 8, 12, sessionOffset + 12, sessionOffset + 16};

        for (int offset : lengthOffsets) {
            byte[] modified = response.clone();
            ByteBuffer lengths = ByteBuffer.wrap(modified).order(ByteOrder.LITTLE_ENDIAN);
            lengths.putInt(offset, -1);
            assertInvalidResponseLength(modified);
            lengths.putInt(offset, response.length);
            assertInvalidResponseLength(modified);
        }
    }

    @Test
    // The session key and signature must consume the entire remaining payload.
    void missingOrExtraSessionPayloadBytesAreRejected() {
        byte[] response = EnclavePackageTest.getHealthReportCertificate();

        assertInvalidResponseLength(Arrays.copyOf(response, response.length - 1));
        assertInvalidResponseLength(Arrays.copyOf(response, response.length + 1));
    }

    @Test
    // The declared session info size must match the session bytes that follow it.
    void mismatchedSessionInfoSizeIsRejected() {
        byte[] response = EnclavePackageTest.getHealthReportCertificate();
        int sessionOffset = sessionInfoOffset(response);
        int sessionInfoSize = ByteBuffer.wrap(response).order(ByteOrder.LITTLE_ENDIAN).getInt(sessionOffset);

        for (int mismatchedSize : new int[] {sessionInfoSize - 1, sessionInfoSize + 1}) {
            byte[] modified = response.clone();
            ByteBuffer.wrap(modified).order(ByteOrder.LITTLE_ENDIAN).putInt(sessionOffset, mismatchedSize);
            assertInvalidResponseLength(modified);
        }
    }

    @Test
    // Cached AE v3 metadata must not let a rejected report establish a session on the next attempt.
    void rejectedReportRequiresFreshAttestationOnMetadataCacheRetry() throws Exception {
        try (RetryFixture fixture = new RetryFixture()) {
            for (int attempt = 1; attempt <= 2; attempt++) {
                fixture.respondWith(false);
                SQLServerException exception = assertThrows(SQLServerException.class, fixture::execute);
                assertEquals(SQLServerResource.getResource("R_InvalidEnclavePolicy"), exception.getMessage());
                fixture.assertNoSession();
                assertEquals(attempt, fixture.executions.get());
                assertTrue(fixture.metadataCached());
            }
            fixture.assertNoPendingResponse();

            fixture.respondWith(true);
            fixture.execute();
            assertEquals(3, fixture.executions.get());
            fixture.assertEstablishedSession();
            fixture.assertNoPendingResponse();
        }
    }

    private static int sessionInfoOffset(byte[] response) {
        ByteBuffer header = ByteBuffer.wrap(response).order(ByteOrder.LITTLE_ENDIAN);
        return 16 + header.getInt(4) + header.getInt(8) + header.getInt(12);
    }

    private static void assertInvalidResponseLength(byte[] response) {
        SQLServerException exception = assertThrows(SQLServerException.class,
                () -> new VSMAttestationResponse(response));
        assertEquals(SQLServerResource.getResource("R_EnclaveResponseLengthError"), exception.getMessage());
    }

    private static void assertRejected(VSMAttestationResponse response, String expectedErrorKey) {
        SQLServerException exception = assertThrows(SQLServerException.class, response::validateStatementSignature);
        assertEquals(SQLServerResource.getResource(expectedErrorKey), exception.getMessage());
    }

    /*
     * Builds a signed VBS report whose report data binds to the enclave public key, so tests reach identity policy
     * validation only after the signature and public-key binding checks have succeeded.
     */
    private static byte[] createResponse(int reportSize, int identityOffsetToChange, int platformSvn, int flags)
            throws Exception {
        byte[] signedStatement = new byte[VSMAttestationResponse.ENCLAVE_IDENTITY_OFFSET
                + VSMAttestationResponse.ENCLAVE_IDENTITY_SIZE];
        ByteBuffer statement = ByteBuffer.wrap(signedStatement).order(ByteOrder.LITTLE_ENDIAN);
        statement.putInt(reportSize).putInt(1);
        byte[] reportData = java.security.MessageDigest.getInstance("SHA-256").digest(ENCLAVE_PUBLIC_KEY);
        System.arraycopy(reportData, 0, signedStatement, 8, reportData.length);

        System.arraycopy(OWNER_ID, 0, signedStatement, VSMAttestationResponse.OWNER_ID_OFFSET, OWNER_ID.length);
        System.arraycopy(AUTHOR_ID, 0, signedStatement, VSMAttestationResponse.AUTHOR_ID_OFFSET, AUTHOR_ID.length);
        System.arraycopy(FAMILY_ID, 0, signedStatement, VSMAttestationResponse.FAMILY_ID_OFFSET, FAMILY_ID.length);
        System.arraycopy(IMAGE_ID, 0, signedStatement, VSMAttestationResponse.IMAGE_ID_OFFSET, IMAGE_ID.length);
        if (identityOffsetToChange >= 0) {
            signedStatement[identityOffsetToChange] ^= (byte) 0xFF;
        }
        statement.putInt(VSMAttestationResponse.PLATFORM_SVN_OFFSET, platformSvn);
        statement.putInt(VSMAttestationResponse.FLAGS_OFFSET, flags);

        Signature reportSignature;
        try {
            reportSignature = Signature.getInstance("RSASSA-PSS");
        } catch (java.security.NoSuchAlgorithmException e) {
            // JDK 8 runtimes without RSASSA-PSS use the driver's existing Bouncy Castle fallback.
            SQLServerBouncyCastleLoader.loadBouncyCastle();
            reportSignature = Signature.getInstance("RSASSA-PSS");
        }
        reportSignature.setParameter(new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1));
        reportSignature.initSign(signingKeyPair.getPrivate());
        reportSignature.update(signedStatement);
        byte[] signature = reportSignature.sign();

        int packageSize = 24 + signedStatement.length + signature.length;
        ByteBuffer reportPackage = ByteBuffer.allocate(packageSize).order(ByteOrder.LITTLE_ENDIAN);
        reportPackage.putInt(packageSize).putInt(1).putInt(1).putInt(signedStatement.length).putInt(signature.length)
                .putInt(0).put(signedStatement).put(signature);

        // Match the captured SQL Server layout: totalSize excludes its own field and the session section.
        int totalSize = 12 + ENCLAVE_PUBLIC_KEY.length + healthCertificate.length + packageSize;
        int sessionInfoSize = 16;
        ByteBuffer response = ByteBuffer.allocate(4 + totalSize + 4 + sessionInfoSize).order(ByteOrder.LITTLE_ENDIAN);
        response.putInt(totalSize).putInt(ENCLAVE_PUBLIC_KEY.length).putInt(healthCertificate.length)
                .putInt(packageSize).put(ENCLAVE_PUBLIC_KEY).put(healthCertificate).put(reportPackage.array())
                .putInt(sessionInfoSize).putLong(0).putInt(0).putInt(0);
        return response.array();
    }

    private static final class RetryFixture implements AutoCloseable {
        final SQLServerVSMEnclaveProvider provider = new SQLServerVSMEnclaveProvider();
        final SQLServerConnection connection;
        final SQLServerStatement statement = mock(SQLServerStatement.class);
        final Parameter[] parameters = {new Parameter(false)};
        final ArrayList<String> parameterNames = new ArrayList<>(Collections.singletonList("@p0"));
        final AtomicInteger executions = new AtomicInteger();
        final String database = "vsm-retry-" + UUID.randomUUID();
        final EnclaveSessionCache sessions;
        byte[] response;

        RetryFixture() throws Exception {
            provider.getAttestationParameters(ATTESTATION_URL);
            sessions = (EnclaveSessionCache) field(SQLServerVSMEnclaveProvider.class, "enclaveCache").get(null);
            connection = mock(SQLServerConnection.class);
            connection.activeConnectionProperties = new Properties();
            connection.activeConnectionProperties.setProperty("databaseName", database);
            field(SQLServerConnection.class, "enclaveAttestationUrl").set(connection, ATTESTATION_URL);
            field(SQLServerConnection.class, "enclaveProvider").set(connection, provider);
            when(connection.enclaveEstablished()).thenCallRealMethod();
            when(connection.getServerName()).thenReturn(SERVER);
            when(connection.getCatalog()).thenReturn(database);
            when(connection.getServerColumnEncryptionVersion()).thenReturn(ColumnEncryptionVersion.AE_V3);
            when(connection.isAEv2()).thenReturn(true);
            when(connection.prepareStatement(anyString())).thenAnswer(invocation -> transport(invocation.getArgument(0)));
        }

        void respondWith(boolean validIdentity) throws Exception {
            response = createVsmResponse(validIdentity);
        }

        void execute() throws SQLServerException {
            provider.createEnclaveSession(connection, statement, SQL, "@p0 int", parameters, parameterNames);
        }

        boolean metadataCached() throws SQLServerException {
            return ParameterMetaDataCache.getQueryMetadata(parameters, parameterNames, connection, statement, SQL);
        }

        void assertNoSession() {
            assertNull(provider.getEnclaveSession());
            assertNull(sessions.getSession(SERVER + database + ATTESTATION_URL));
        }

        void assertNoPendingResponse() throws Exception {
            assertNull(field(SQLServerVSMEnclaveProvider.class, "hgsResponse").get(provider));
        }

        void assertEstablishedSession() {
            assertNotNull(provider.getEnclaveSession());
            assertNotNull(sessions.getSession(SERVER + database + ATTESTATION_URL));
        }

        private SQLServerPreparedStatement transport(String query) throws Exception {
            SQLServerPreparedStatement preparedStatement = mock(SQLServerPreparedStatement.class);
            ResultSet keys = mock(ResultSet.class);
            ResultSet metadata = mock(ResultSet.class);
            when(metadata.next()).thenReturn(true, false);
            when(metadata.getString(DescribeParameterEncryptionResultSet2.PARAMETERNAME.value())).thenReturn("@p0");
            when(metadata.getInt(DescribeParameterEncryptionResultSet2.COLUMNENCRYPTIONTYPE.value()))
                    .thenReturn((int) SQLServerEncryptionType.PLAINTEXT.value);
            SQLServerResultSet attestation = mock(SQLServerResultSet.class);
            when(attestation.next()).thenReturn(true, false);
            when(attestation.getBytes(1)).thenAnswer(invocation -> response);
            when(preparedStatement.executeQueryInternal()).thenAnswer(invocation -> {
                executions.incrementAndGet();
                return keys;
            });
            when(preparedStatement.getMoreResults()).thenReturn(true, query.endsWith("?,?,?"), false);
            when(preparedStatement.getResultSet()).thenReturn(metadata, attestation);
            return preparedStatement;
        }

        @Override
        public void close() {
            ParameterMetaDataCache.removeCacheEntry(connection, SQL);
            provider.invalidateEnclaveSession();
        }
    }

    private static byte[] createVsmResponse(boolean validIdentity) throws Exception {
        KeyPairGenerator rsaGenerator = KeyPairGenerator.getInstance("RSA");
        rsaGenerator.initialize(2048);
        KeyPair enclaveRsa = rsaGenerator.generateKeyPair();
        byte[] enclavePublicKey = encodeRsaPublicKey((RSAPublicKey) enclaveRsa.getPublic());

        byte[] statement = new byte[VSMAttestationResponse.ENCLAVE_IDENTITY_OFFSET
                + VSMAttestationResponse.ENCLAVE_IDENTITY_SIZE];
        ByteBuffer signedStatement = ByteBuffer.wrap(statement).order(ByteOrder.LITTLE_ENDIAN);
        signedStatement.putInt(statement.length).putInt(1);
        System.arraycopy(java.security.MessageDigest.getInstance("SHA-256").digest(enclavePublicKey), 0, statement, 8,
                32);
        System.arraycopy(OWNER_ID, 0, statement, VSMAttestationResponse.OWNER_ID_OFFSET, OWNER_ID.length);
        if (!validIdentity) {
            statement[VSMAttestationResponse.OWNER_ID_OFFSET] ^= (byte) 0xFF;
        }
        System.arraycopy(AUTHOR_ID, 0, statement, VSMAttestationResponse.AUTHOR_ID_OFFSET, AUTHOR_ID.length);
        System.arraycopy(FAMILY_ID, 0, statement, VSMAttestationResponse.FAMILY_ID_OFFSET, FAMILY_ID.length);
        System.arraycopy(IMAGE_ID, 0, statement, VSMAttestationResponse.IMAGE_ID_OFFSET, IMAGE_ID.length);
        signedStatement.putInt(VSMAttestationResponse.PLATFORM_SVN_OFFSET, 1);

        Signature reportSignature = newPssSignature();
        reportSignature.initSign(signingKeyPair.getPrivate());
        reportSignature.update(statement);
        byte[] statementSignature = reportSignature.sign();
        int packageSize = 24 + statement.length + statementSignature.length;
        ByteBuffer reportPackage = ByteBuffer.allocate(packageSize).order(ByteOrder.LITTLE_ENDIAN);
        reportPackage.putInt(packageSize).putInt(1).putInt(1).putInt(statement.length)
                .putInt(statementSignature.length).putInt(0).put(statement).put(statementSignature);

        KeyPairGenerator ecGenerator = KeyPairGenerator.getInstance("EC");
        ecGenerator.initialize(new ECGenParameterSpec("secp384r1"));
        ECPublicKey dhPublicKey = (ECPublicKey) ecGenerator.generateKeyPair().getPublic();
        byte[] dhKey = ByteBuffer.allocate(BaseAttestationRequest.ENCLAVE_LENGTH)
                .put(BaseAttestationRequest.ECDH_MAGIC).put(coordinate(dhPublicKey.getW().getAffineX()))
                .put(coordinate(dhPublicKey.getW().getAffineY())).array();
        byte[] dhSignature = sign(dhKey, enclaveRsa);

        // Match the captured SQL Server layout: totalSize excludes its own field and the session section.
        int totalSize = 12 + enclavePublicKey.length + healthCertificate.length + packageSize;
        int sessionInfoSize = 16 + dhKey.length + dhSignature.length;
        ByteBuffer response = ByteBuffer.allocate(4 + totalSize + 4 + sessionInfoSize).order(ByteOrder.LITTLE_ENDIAN);
        response.putInt(totalSize).putInt(enclavePublicKey.length).putInt(healthCertificate.length)
                .putInt(packageSize).put(enclavePublicKey).put(healthCertificate).put(reportPackage.array())
                .putInt(sessionInfoSize).putLong(1).putInt(dhKey.length).putInt(dhSignature.length).put(dhKey)
                .put(dhSignature);
        return response.array();
    }

    private static byte[] encodeRsaPublicKey(RSAPublicKey publicKey) {
        byte[] exponent = unsigned(publicKey.getPublicExponent());
        byte[] modulus = unsigned(publicKey.getModulus());
        return ByteBuffer.allocate(24 + exponent.length + modulus.length).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(0x31415352).putInt(2048).putInt(exponent.length).putInt(modulus.length).putInt(0).putInt(0)
                .put(exponent).put(modulus).array();
    }

    private static byte[] unsigned(BigInteger integer) {
        byte[] bytes = integer.toByteArray();
        return bytes[0] == 0 ? Arrays.copyOfRange(bytes, 1, bytes.length) : bytes;
    }

    private static byte[] coordinate(BigInteger integer) {
        byte[] bytes = unsigned(integer);
        byte[] result = new byte[BaseAttestationRequest.BIG_INTEGER_SIZE];
        System.arraycopy(bytes, 0, result, result.length - bytes.length, bytes.length);
        return result;
    }

    private static byte[] sign(byte[] data, KeyPair keyPair) throws Exception {
        Signature signature = Signature.getInstance("SHA256withRSA");
        signature.initSign(keyPair.getPrivate());
        signature.update(data);
        return signature.sign();
    }

    private static Signature newPssSignature() throws Exception {
        Signature signature;
        try {
            signature = Signature.getInstance("RSASSA-PSS");
        } catch (java.security.NoSuchAlgorithmException e) {
            SQLServerBouncyCastleLoader.loadBouncyCastle();
            signature = Signature.getInstance("RSASSA-PSS");
        }
        signature.setParameter(new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1));
        return signature;
    }

    private static Field field(Class<?> type, String name) throws Exception {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }
}
