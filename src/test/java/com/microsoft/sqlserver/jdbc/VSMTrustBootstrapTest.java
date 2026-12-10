/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import javax.net.ssl.HttpsURLConnection;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;


class VSMTrustBootstrapTest {
    private static KeyPair approvedKey;
    private static X509Certificate approvedCertificate;
    private static X509Certificate otherCertificate;

    @TempDir
    Path directory;

    @BeforeAll
    static void createCertificates() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        approvedKey = generator.generateKeyPair();
        approvedCertificate = certificate(approvedKey, "approved", Instant.now().plusSeconds(3600));
        otherCertificate = certificate(generator.generateKeyPair(), "other", Instant.now().plusSeconds(3600));
    }

    @Test
    void httpRequiresProvisionedSigningCertificates() {
        assertThrows(SQLServerException.class,
                () -> new SQLServerVSMEnclaveProvider().getAttestationParameters("http://hgs.example/Attestation"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"file:///certificates", "ftp://hgs.example/Attestation", "https:///Attestation",
            "https://user@hgs.example/Attestation", "https://hgs.example/Attestation?other=service",
            "https://hgs.example/Attestation#fragment"})
    void rejectsUnsupportedEndpoints(String url) {
        assertThrows(SQLServerException.class, () -> new SQLServerVSMEnclaveProvider().getAttestationParameters(url));
    }

    @Test
    void httpsDoesNotFetchCertificatesDuringParameterInitialization() {
        assertDoesNotThrow(
                () -> new SQLServerVSMEnclaveProvider().getAttestationParameters("https://hgs.example/Attestation"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"DER", "PEM", "PKCS7"})
    void provisionedCertificatesAllowHttpWithoutDownloading(String format) throws Exception {
        byte[] encoded = approvedCertificate.getEncoded();
        if ("PEM".equals(format)) {
            encoded = ("-----BEGIN CERTIFICATE-----\n" + Base64.getEncoder().encodeToString(encoded)
                    + "\n-----END CERTIFICATE-----\n").getBytes(StandardCharsets.US_ASCII);
        } else if ("PKCS7".equals(format)) {
            encoded = CertificateFactory.getInstance("X.509")
                    .generateCertPath(Collections.singletonList(approvedCertificate)).getEncoded("PKCS7");
        }
        SQLServerVSMEnclaveProvider provider = provider(encoded);
        provider.getAttestationParameters("http://unused.invalid/Attestation");
        byte[] certificates = provider.getAttestationCertificates();
        assertArrayEquals(approvedCertificate.getEncoded(), certificates);
        certificates[0] ^= 1;
        assertArrayEquals(approvedCertificate.getEncoded(), provider.getAttestationCertificates());
    }

    @Test
    void rejectsUnreadableEmptyMalformedAndExpiredBundles() throws Exception {
        assertThrows(SQLServerException.class,
                () -> new SQLServerVSMEnclaveProvider(directory.resolve("missing.cer").toString()));
        for (byte[] bytes : new byte[][] {new byte[0], new byte[] {1, 2, 3},
                certificate(approvedKey, "expired", Instant.now().minusSeconds(1)).getEncoded()}) {
            Path file = writeBundle(bytes);
            SQLServerException error = assertThrows(SQLServerException.class,
                    () -> new SQLServerVSMEnclaveProvider(file.toString()));
            assertEquals(SQLServerResource.getResource("R_HgsSigningCertificateError"), error.getMessage());
            assertNotNull(error.getCause());
        }
    }

    @Test
    void onlyProvisionedSignersCanValidateHealthCertificate() throws Exception {
        SQLServerVSMEnclaveProvider provider = provider(approvedCertificate.getEncoded());
        String url = "https://" + UUID.randomUUID() + ".invalid/Attestation";
        provider.getAttestationParameters(url);
        ConcurrentHashMap<String, X509CertificateEntry> cache = certificateCache();
        cache.put(url, new X509CertificateEntry(otherCertificate.getEncoded()));
        try {
            assertDoesNotThrow(() -> response(approvedCertificate).validateCert(provider.getAttestationCertificates()));
            assertThrows(SQLServerException.class,
                    () -> response(otherCertificate).validateCert(provider.getAttestationCertificates()));
        } finally {
            cache.remove(url);
        }
    }

    @Test
    void rotationChangesSessionIdentityEvenWhenBundlePathIsUnchanged() throws Exception {
        Path file = writeBundle(approvedCertificate.getEncoded());
        SQLServerVSMEnclaveProvider original = new SQLServerVSMEnclaveProvider(file.toString());
        original.getAttestationParameters("http://hgs.example/Attestation");
        Files.write(file, otherCertificate.getEncoded());
        SQLServerVSMEnclaveProvider replacement = new SQLServerVSMEnclaveProvider(file.toString());
        replacement.getAttestationParameters("http://hgs.example/Attestation");
        assertNotEquals(original.getSessionCacheKey("server", "database"),
                replacement.getSessionCacheKey("server", "database"));
        assertArrayEquals(approvedCertificate.getEncoded(), original.getAttestationCertificates());
        assertArrayEquals(otherCertificate.getEncoded(), replacement.getAttestationCertificates());
    }

    @Test
    void overlappingRotationAcceptsBothApprovedSigners() throws Exception {
        ByteArrayOutputStream bundle = new ByteArrayOutputStream();
        bundle.write(approvedCertificate.getEncoded());
        bundle.write(otherCertificate.getEncoded());
        SQLServerVSMEnclaveProvider provider = provider(bundle.toByteArray());
        provider.getAttestationParameters("http://unused.invalid/Attestation");
        response(approvedCertificate).validateCert(provider.getAttestationCertificates());
        response(otherCertificate).validateCert(provider.getAttestationCertificates());
    }

    @Test
    void sessionReuseRequiresMatchingCertificateContentsAndEndpointBoundaries() throws Exception {
        SQLServerVSMEnclaveProvider original = provider(approvedCertificate.getEncoded());
        SQLServerVSMEnclaveProvider sameTrust = provider(approvedCertificate.getEncoded());
        SQLServerVSMEnclaveProvider changedTrust = provider(otherCertificate.getEncoded());
        String url = "https://hgs.example/Attestation";
        for (SQLServerVSMEnclaveProvider provider : new SQLServerVSMEnclaveProvider[] {original, sameTrust,
                changedTrust}) {
            provider.getAttestationParameters(url);
        }
        String database = UUID.randomUUID().toString();
        EnclaveSession session = new EnclaveSession(new byte[8], new byte[32]);
        EnclaveSessionCache cache = (EnclaveSessionCache) field(SQLServerVSMEnclaveProvider.class, "enclaveCache")
                .get(null);
        cache.addEntry(original.getSessionCacheKey("server", database), new VSMAttestationParameters(), session);
        try {
            executeWithoutAttestation(sameTrust, database);
            assertSame(session, sameTrust.getEnclaveSession());
            executeWithoutAttestation(changedTrust, database);
            assertNull(changedTrust.getEnclaveSession());
            SQLServerVSMEnclaveProvider https = new SQLServerVSMEnclaveProvider();
            https.getAttestationParameters(url);
            executeWithoutAttestation(https, database);
            assertNull(https.getEnclaveSession());
            assertNotEquals(original.getSessionCacheKey("ab", "c"), original.getSessionCacheKey("a", "bc"));
        } finally {
            cache.removeEntry(session);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void rejectedAttestationDoesNotPublishDownloadedCertificates(int failure) throws Exception {
        SQLServerVSMEnclaveProvider provider = new SQLServerVSMEnclaveProvider();
        String url = "https://" + UUID.randomUUID() + ".invalid/Attestation";
        provider.getAttestationParameters(url);
        ConcurrentHashMap<String, X509CertificateEntry> cache = certificateCache();
        VSMAttestationResponse candidate = mock(VSMAttestationResponse.class);
        field(VSMAttestationResponse.class, "healthCert").set(candidate,
                failure == 0 ? otherCertificate : approvedCertificate);
        doCallRealMethod().when(candidate).validateCert(Mockito.any(byte[].class));
        if (failure == 1) {
            doThrow(new SQLServerException("Report rejected", null)).when(candidate).validateStatementSignature();
        } else if (failure == 2) {
            doThrow(new SQLServerException("DH key rejected", null)).when(candidate).validateDHPublicKey();
        }
        try (MockedStatic<SQLServerVSMEnclaveProvider> transport = mockStatic(SQLServerVSMEnclaveProvider.class,
                Mockito.CALLS_REAL_METHODS)) {
            transport.when(
                    () -> SQLServerVSMEnclaveProvider.readSigningCertificates(Mockito.any(HttpsURLConnection.class)))
                    .thenReturn(approvedCertificate.getEncoded());
            Method validate = SQLServerVSMEnclaveProvider.class.getDeclaredMethod("validateAttestationResponse",
                    VSMAttestationResponse.class);
            validate.setAccessible(true);
            InvocationTargetException error = assertThrows(InvocationTargetException.class,
                    () -> validate.invoke(provider, candidate));
            assertTrue(error.getCause() instanceof SQLServerException);
            assertNull(cache.get(url));
            assertNull(provider.getEnclaveSession());
        } finally {
            cache.remove(url);
        }
    }

    @Test
    void successfulValidationPublishesCertificatesWithoutExtendingExistingCacheLifetime() throws Exception {
        SQLServerVSMEnclaveProvider provider = new SQLServerVSMEnclaveProvider();
        String url = "https://" + UUID.randomUUID() + ".invalid/Attestation";
        provider.getAttestationParameters(url);
        ConcurrentHashMap<String, X509CertificateEntry> cache = certificateCache();
        try (MockedStatic<SQLServerVSMEnclaveProvider> transport = mockStatic(SQLServerVSMEnclaveProvider.class,
                Mockito.CALLS_REAL_METHODS)) {
            transport.when(
                    () -> SQLServerVSMEnclaveProvider.readSigningCertificates(Mockito.any(HttpsURLConnection.class)))
                    .thenReturn(approvedCertificate.getEncoded());
            Method validate = SQLServerVSMEnclaveProvider.class.getDeclaredMethod("validateAttestationResponse",
                    VSMAttestationResponse.class);
            validate.setAccessible(true);
            VSMAttestationResponse candidate = mock(VSMAttestationResponse.class);
            validate.invoke(provider, candidate);
            X509CertificateEntry first = cache.get(url);
            assertNotNull(first);
            assertArrayEquals(approvedCertificate.getEncoded(), first.getCertificates());
            validate.invoke(provider, candidate);
            assertSame(first, cache.get(url));
        } finally {
            cache.remove(url);
        }
    }

    @Test
    void previousAttemptCannotSupplyCandidateForNewSession() throws Exception {
        SQLServerVSMEnclaveProvider provider = provider(approvedCertificate.getEncoded());
        provider.getAttestationParameters("http://unused.invalid/Attestation");
        field(SQLServerVSMEnclaveProvider.class, "hgsResponse").set(provider, response(approvedCertificate));
        executeWithoutAttestation(provider, UUID.randomUUID().toString());
        assertNull(provider.getEnclaveSession());
        assertNull(field(SQLServerVSMEnclaveProvider.class, "hgsResponse").get(provider));
    }

    @ParameterizedTest
    @ValueSource(ints = {301, 302, 303, 307, 308, 404, 500})
    void rejectsRedirectsAndUnsuccessfulResponses(int status) throws Exception {
        HttpsURLConnection connection = mock(HttpsURLConnection.class);
        when(connection.getResponseCode()).thenReturn(status);
        assertThrows(IOException.class, () -> SQLServerVSMEnclaveProvider.readSigningCertificates(connection));
        verify(connection).setInstanceFollowRedirects(false);
        verify(connection, never()).getInputStream();
        verify(connection).disconnect();
    }

    @Test
    void readsAndClosesCompleteResponseWithoutUsingAvailable() throws Exception {
        byte[] json = "[0, 127, 128, 255]".getBytes(StandardCharsets.UTF_8);
        InputStream input = new ByteArrayInputStream(json) {
            @Override
            public synchronized int read(byte[] bytes, int offset, int length) {
                return super.read(bytes, offset, Math.min(1, length));
            }

            @Override
            public synchronized int available() {
                return 0;
            }
        };
        HttpsURLConnection connection = connection(input);
        assertArrayEquals(new byte[] {0, 127, -128, -1},
                SQLServerVSMEnclaveProvider.readSigningCertificates(connection));
        verify(connection).disconnect();
    }

    @ParameterizedTest
    @ValueSource(strings = {"[]", "{}", "[256]", "[-1]", "[1,]", "[value]", "[1", "[1.0]"})
    void malformedResponsesFailExplicitly(String json) throws Exception {
        HttpsURLConnection connection = connection(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
        assertThrows(IOException.class, () -> SQLServerVSMEnclaveProvider.readSigningCertificates(connection));
        verify(connection).disconnect();
    }

    @Test
    void acceptsResponseAtLimitAndRejectsOneExtraByte() throws Exception {
        byte[] response = new byte[1024 * 1024];
        Arrays.fill(response, (byte) ' ');
        System.arraycopy("[1]".getBytes(StandardCharsets.UTF_8), 0, response, 0, 3);
        assertArrayEquals(new byte[] {1},
                SQLServerVSMEnclaveProvider.readSigningCertificates(connection(new ByteArrayInputStream(response))));
        InputStream input = Mockito.spy(new ByteArrayInputStream(Arrays.copyOf(response, response.length + 1)));
        HttpsURLConnection connection = connection(input);
        assertThrows(IOException.class, () -> SQLServerVSMEnclaveProvider.readSigningCertificates(connection));
        verify(input).close();
        verify(connection).disconnect();
    }

    @Test
    void datasourcePreservesPropertyThroughUrlAndReference() throws Exception {
        SQLServerDataSource source = new SQLServerDataSource();
        source.setEnclaveAttestationSigningCertificate("approved-signers.p7b");
        assertEquals("approved-signers.p7b", source.getEnclaveAttestationSigningCertificate());
        SQLServerDataSource restored = (SQLServerDataSource) new SQLServerDataSourceObjectFactory()
                .getObjectInstance(source.getReference(), null, null, null);
        assertEquals(source.getEnclaveAttestationSigningCertificate(),
                restored.getEnclaveAttestationSigningCertificate());
        assertEquals("approved-signers.p7b",
                Util.parseUrl("jdbc:sqlserver://localhost;enclaveAttestationSigningCertificate=approved-signers.p7b",
                        java.util.logging.Logger.getLogger("VSMTrustBootstrapTest"))
                        .getProperty("enclaveAttestationSigningCertificate"));
    }

    private SQLServerVSMEnclaveProvider provider(byte[] bytes) throws Exception {
        return new SQLServerVSMEnclaveProvider(writeBundle(bytes).toString());
    }

    private Path writeBundle(byte[] bytes) throws IOException {
        Path file = directory.resolve(UUID.randomUUID() + ".cer");
        return Files.write(file, bytes);
    }

    private static HttpsURLConnection connection(InputStream input) throws IOException {
        HttpsURLConnection connection = mock(HttpsURLConnection.class);
        when(connection.getResponseCode()).thenReturn(200);
        when(connection.getInputStream()).thenReturn(input);
        return connection;
    }

    private static X509Certificate certificate(KeyPair key, String name, Instant expires) throws Exception {
        X500Name subject = new X500Name("CN=" + name);
        return new JcaX509CertificateConverter().getCertificate(new JcaX509v3CertificateBuilder(subject, BigInteger.ONE,
                Date.from(Instant.now().minusSeconds(3600)), Date.from(expires), subject, key.getPublic())
                .build(new JcaContentSignerBuilder("SHA256withRSA").build(key.getPrivate())));
    }

    private static VSMAttestationResponse response(X509Certificate certificate) throws Exception {
        byte[] encoded = certificate.getEncoded();
        // Only the certificate portion is consumed by validateCert; report and session fields are unused here.
        ByteBuffer bytes = ByteBuffer.allocate(36 + encoded.length).order(ByteOrder.LITTLE_ENDIAN);
        bytes.putInt(bytes.capacity()).putInt(0).putInt(encoded.length).putInt(0).put(encoded);
        bytes.putInt(20).putLong(0).putInt(0).putInt(0);
        return new VSMAttestationResponse(bytes.array());
    }

    private static void executeWithoutAttestation(SQLServerVSMEnclaveProvider provider,
            String database) throws Exception {
        SQLServerConnection connection = mock(SQLServerConnection.class);
        when(connection.getServerName()).thenReturn("server");
        when(connection.getCatalog()).thenReturn(database);
        when(connection.getServerColumnEncryptionVersion()).thenReturn(ColumnEncryptionVersion.AE_V2);
        when(connection.enclaveEstablished()).thenAnswer(invocation -> null != provider.getEnclaveSession());
        when(connection.prepareStatement(anyString())).thenReturn(mock(SQLServerPreparedStatement.class));
        provider.createEnclaveSession(connection, mock(SQLServerStatement.class), "SELECT 1", "", null,
                new ArrayList<>());
    }

    private static Field field(Class<?> owner, String name) throws Exception {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentHashMap<String, X509CertificateEntry> certificateCache() throws Exception {
        return (ConcurrentHashMap<String, X509CertificateEntry>) field(SQLServerVSMEnclaveProvider.class,
                "certificateCache").get(null);
    }
}
