/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.X509Certificate;
import java.text.MessageFormat;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.cert.X509CertificateHolder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;


class AASAttestationResponseTest {
    private static final String ATTESTATION_URL = "https://customer.weu.attest.azure.net/attest/SgxEnclave?api-version=2022-08-01";
    private static final String KEY_ID = "aas-test-key";
    private static final byte[] ENCLAVE_PUBLIC_KEY = {1, 2, 3, 4};
    private static final byte[] NONCE = {5, 6, 7, 8};

    private static PrivateKey signingKey;
    private static X509Certificate signingCertificate;
    private static ConcurrentHashMap<String, JWTCertificateEntry> certificateCache;
    private static JWTCertificateEntry previousCertificateEntry;

    @BeforeAll
    static void createSigningCertificate() throws Exception {
        KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
        keyPairGenerator.initialize(2048);
        KeyPair keyPair = keyPairGenerator.generateKeyPair();
        signingKey = keyPair.getPrivate();

        Instant now = Instant.now();
        X500Name subject = new X500Name("CN=AAS Attestation Response Test");
        JcaX509v3CertificateBuilder certificateBuilder = new JcaX509v3CertificateBuilder(subject,
                BigInteger.valueOf(now.toEpochMilli()), Date.from(now.minusSeconds(60)),
                Date.from(now.plusSeconds(3600)), subject, keyPair.getPublic());
        ContentSigner contentSigner = new JcaContentSignerBuilder("SHA256withRSA").build(signingKey);
        X509CertificateHolder certificateHolder = certificateBuilder.build(contentSigner);
        signingCertificate = new JcaX509CertificateConverter().getCertificate(certificateHolder);
        cacheSigningCertificate();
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
    void validSignedTokenIsAccepted() throws Exception {
        JsonObject claims = validClaims();
        AASAttestationResponse response = createResponse(2, createSignedToken(claims));

        assertDoesNotThrow(() -> response.validateToken(ATTESTATION_URL, NONCE));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 3, -1, Integer.MIN_VALUE, Integer.MAX_VALUE})
    void unsupportedEnclaveTypesAreRejected(int enclaveType) throws Exception {
        JsonObject claims = validClaims();
        // Keep the signature and identity binding valid, but use a nonce that differs from the client challenge.
        claims.addProperty("rp_data", Base64.getUrlEncoder().encodeToString(ENCLAVE_PUBLIC_KEY));
        String token = createSignedToken(claims);

        // A signed token with a different nonce must not be accepted under an unknown type.
        SQLServerException exception = assertThrows(SQLServerException.class, () -> createResponse(enclaveType, token));
        assertEquals(MessageFormat.format(SQLServerException.getErrString("R_enclaveTypeInvalid"), enclaveType),
                exception.getMessage());
    }

    @Test
    void unsupportedEnclaveTypeIsRejectedBeforeReadingPayload() {
        // Invalid lengths and an absent payload must not hide the unsupported-type error.
        byte[] header = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN).putInt(16).putInt(-1).putInt(-1)
                .putInt(3).array();

        SQLServerException exception = assertThrows(SQLServerException.class, () -> new AASAttestationResponse(header));
        assertEquals(MessageFormat.format(SQLServerException.getErrString("R_enclaveTypeInvalid"), 3),
                exception.getMessage());
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://customer.weu.attest.azure.net", "https://CUSTOMER.WEU.ATTEST.AZURE.NET",
            "https://customer.weu.attest.azure.net:443"})
    void equivalentIssuerAuthoritiesAreAccepted(String issuer) {
        JsonObject claims = validClaims();
        claims.addProperty("iss", issuer);

        assertDoesNotThrow(() -> validateSignedClaims(claims, 2));
    }

    @Test
    void signedTokenWithForeignIssuerIsRejected() throws Exception {
        JsonObject claims = validClaims();
        claims.addProperty("iss", "https://sharedweu.weu.attest.azure.net");
        // Both providers use the same signing key; only the issuer distinguishes their approvals.
        AASAttestationResponse response = createResponse(2, createSignedToken(claims));

        SQLServerException exception = assertThrows(SQLServerException.class,
                () -> response.validateToken(ATTESTATION_URL, NONCE));
        assertTrue(exception.getMessage().matches(TestUtils.formatErrorMsg("R_AasTokenIssuerError")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://customer.weu.attest.azure.net/another-provider",
            "https://customer.weu.attest.azure.net/", "https://customer.weu.attest.azure.net?provider=other",
            "https://customer.weu.attest.azure.net#other", "https://user@customer.weu.attest.azure.net",
            "https://customer.weu.attest.azure.net:444", "http://customer.weu.attest.azure.net",
            "https://customer.weu.attest.azure.net.example.com", "not a URI"})
    void invalidIssuerAuthoritiesAreRejected(String issuer) {
        JsonObject claims = validClaims();
        claims.addProperty("iss", issuer);

        assertClaimError(claims, "R_AasTokenIssuerError");
    }

    @Test
    void missingIssuerIsRejected() {
        JsonObject claims = validClaims();
        claims.remove("iss");

        assertClaimError(claims, "R_AasTokenIssuerError");
    }

    @Test
    void nonStringIssuerIsRejected() {
        JsonObject claims = validClaims();
        claims.addProperty("iss", 123);

        assertClaimError(claims, "R_AasTokenIssuerError");
    }

    @Test
    void expiredTokenIsRejected() {
        JsonObject claims = validClaims();
        claims.addProperty("exp", Instant.now().getEpochSecond() - 3600);
        assertClaimError(claims, "R_AasTokenLifetimeError");
    }

    @Test
    void notYetValidTokenIsRejected() {
        JsonObject claims = validClaims();
        claims.addProperty("nbf", Instant.now().getEpochSecond() + 3600);
        assertClaimError(claims, "R_AasTokenLifetimeError");
    }

    @Test
    void missingExpirationIsRejected() {
        JsonObject claims = validClaims();
        claims.remove("exp");
        assertClaimError(claims, "R_AasTokenLifetimeError");
    }

    @Test
    void nonNumericExpirationIsRejected() {
        JsonObject claims = validClaims();
        claims.addProperty("exp", "not-a-number");
        assertClaimError(claims, "R_AasTokenLifetimeError");
    }

    @ParameterizedTest
    @ValueSource(strings = {"9223372036854775808", "-9223372036854775809", "9223372036854775807.1",
            "-9223372036854775808.1", "1e30", "-1e30"})
    void outOfRangeNumericDatesAreRejected(String numericDate) {
        for (String claim : new String[] {"exp", "nbf"}) {
            JsonObject claims = validClaims();
            claims.addProperty(claim, new BigDecimal(numericDate));

            assertClaimError(claims, "R_AasTokenLifetimeError");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"18446744073709551616", "-18446744073709551616"})
    void numericDatesThatWrapToValidTimestampsAreRejected(String offset) {
        for (String claim : new String[] {"exp", "nbf"}) {
            JsonObject claims = validClaims();
            BigDecimal validTimestamp = new BigDecimal(claims.get(claim).getAsString());
            claims.addProperty(claim, validTimestamp.add(new BigDecimal(offset)));

            assertClaimError(claims, "R_AasTokenLifetimeError");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "0.0", "0.25", "0.9999999999", "1e-30"})
    void inRangeFractionalNumericDatesAreAccepted(String fraction) {
        JsonObject claims = validClaims();
        for (String claim : new String[] {"exp", "nbf"}) {
            BigDecimal validTimestamp = new BigDecimal(claims.get(claim).getAsString());
            claims.addProperty(claim, validTimestamp.add(new BigDecimal(fraction)));
        }

        assertDoesNotThrow(() -> validateSignedClaims(claims, 2));
    }

    @Test
    void numericDatesAtLongBoundsAreAccepted() {
        JsonObject claims = validClaims();
        claims.addProperty("exp", new BigDecimal("9223372036854775807.0"));
        claims.addProperty("nbf", new BigDecimal("-9.223372036854775808e18"));

        assertDoesNotThrow(() -> validateSignedClaims(claims, 2));
    }

    @Test
    void invalidValidityWindowIsRejected() {
        JsonObject claims = validClaims();
        long expiration = Instant.now().getEpochSecond() + 3600;
        claims.addProperty("exp", expiration);
        claims.addProperty("nbf", expiration);
        assertClaimError(claims, "R_AasTokenLifetimeError");
    }

    @Test
    void validVbsClaimsAreAccepted() {
        JsonObject claims = validClaims();
        claims.addProperty("rp_data", Base64.getUrlEncoder().withoutPadding().encodeToString(NONCE));
        assertDoesNotThrow(() -> validateSignedClaims(claims, 1));
    }

    @Test
    void missingNotBeforeIsAccepted() {
        JsonObject claims = validClaims();
        claims.remove("nbf");

        assertDoesNotThrow(() -> validateSignedClaims(claims, 2));
    }

    @Test
    void clockSkewWithinAllowanceIsAccepted() {
        JsonObject recentlyExpiredClaims = validClaims();
        recentlyExpiredClaims.addProperty("exp", Instant.now().getEpochSecond() - 60);
        recentlyExpiredClaims.remove("nbf");
        assertDoesNotThrow(() -> validateSignedClaims(recentlyExpiredClaims, 2));

        JsonObject notYetValidClaims = validClaims();
        notYetValidClaims.addProperty("nbf", Instant.now().getEpochSecond() + 60);
        assertDoesNotThrow(() -> validateSignedClaims(notYetValidClaims, 2));
    }

    @Test
    void mismatchedEnclaveKeyIsRejected() {
        JsonObject claims = validClaims();
        claims.addProperty("aas-ehd", Base64.getUrlEncoder().encodeToString(NONCE));

        assertClaimError(claims, "R_AasEhdError");
    }

    @Test
    void mismatchedVbsNonceIsRejected() {
        JsonObject claims = validClaims();
        claims.addProperty("rp_data", Base64.getUrlEncoder().encodeToString(ENCLAVE_PUBLIC_KEY));

        SQLServerException exception = assertThrows(SQLServerException.class, () -> validateSignedClaims(claims, 1));
        assertTrue(exception.getMessage().matches(TestUtils.formatErrorMsg("R_VbsRpDataError")));
    }

    @Test
    void modifiedSignedPayloadIsRejected() throws Exception {
        String token = createSignedToken(validClaims());
        JsonObject modifiedClaims = validClaims();
        modifiedClaims.addProperty("jti", "modified");
        String encodedClaims = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(modifiedClaims.toString().getBytes(StandardCharsets.UTF_8));
        String modifiedToken = token.substring(0, token.indexOf('.') + 1) + encodedClaims
                + token.substring(token.lastIndexOf('.'));

        assertTokenError(createResponse(2, modifiedToken));
    }

    private static JsonObject validClaims() {
        JsonObject claims = new JsonObject();
        claims.addProperty("iss", "https://customer.weu.attest.azure.net");
        claims.addProperty("nbf", Instant.now().getEpochSecond() - 60);
        claims.addProperty("exp", Instant.now().getEpochSecond() + 3600);
        claims.addProperty("aas-ehd", Base64.getUrlEncoder().withoutPadding().encodeToString(ENCLAVE_PUBLIC_KEY));
        return claims;
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://customer.weu.attest.azure.net/certs",
            "https://CUSTOMER.WEU.ATTEST.AZURE.NET:443/certs",
            "https://customer.weu.attest.azure.net/certs?version=1",
            "https://customer.weu.attest.azure.net/certs#keys"})
    void jwksUriOnConfiguredAuthorityIsAccepted(String jwksUri) throws Exception {
        URL url = AASAttestationResponse.getTrustedJwksUrl(new JsonPrimitive(jwksUri), ATTESTATION_URL);
        assertEquals(jwksUri, url.toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://customer.weu.attest.azure.net/certs",
            "https://sharedweu.weu.attest.azure.net/certs", "https://customer.weu.attest.azure.net:444/certs",
            "https://customer.weu.attest.azure.net.example.com/certs",
            "https://user@customer.weu.attest.azure.net/certs", "https://127.0.0.1/certs", "file:///etc/passwd",
            "ftp://customer.weu.attest.azure.net/certs", "/certs", "not a URI"})
    void jwksUriOutsideConfiguredAuthorityIsRejected(String jwksUri) {
        assertJwksUriError(new JsonPrimitive(jwksUri));
    }

    @Test
    void missingOrNonStringJwksUriIsRejected() {
        assertJwksUriError(null);
        assertJwksUriError(JsonNull.INSTANCE);
        assertJwksUriError(new JsonPrimitive(443));
        assertJwksUriError(new JsonArray());
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://customer.weu.attest.azure.net/attest",
            "https://user@customer.weu.attest.azure.net/attest",
            "https://customer.weu.attest.azure.net:444/attest", "not a URI"})
    void invalidConfiguredAuthorityIsRejectedForJwks(String attestationUrl) {
        SQLServerException exception = assertThrows(SQLServerException.class,
                () -> AASAttestationResponse.getTrustedJwksUrl(
                        new JsonPrimitive("https://customer.weu.attest.azure.net/certs"), attestationUrl));
        assertEquals(SQLServerResource.getResource("R_AasJwksUriError"), exception.getMessage());
    }

    @Test
    void matchingNonDefaultPortsAreAcceptedForJwks() throws Exception {
        String jwksUri = "https://customer.weu.attest.azure.net:444/certs";
        assertEquals(jwksUri, AASAttestationResponse.getTrustedJwksUrl(new JsonPrimitive(jwksUri),
                "https://customer.weu.attest.azure.net:444/attest").toString());
    }

    @Test
    void jwksRedirectIsNotFollowed() throws Exception {
        IOException error = assertThrows(IOException.class,
                () -> exchange("HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/keys\r\n"
                        + "Content-Length: 0\r\nConnection: close\r\n\r\n", false));
        assertEquals(
                new MessageFormat(SQLServerResource.getResource("R_AasJwksResponseError")).format(new Object[] {302}),
                error.getMessage());
    }

    @Test
    void metadataRedirectIsNotFollowed() throws Exception {
        IOException error = assertThrows(IOException.class,
                () -> exchange("HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/metadata\r\n"
                        + "Content-Length: 0\r\nConnection: close\r\n\r\n", true));
        assertEquals(new MessageFormat(SQLServerResource.getResource("R_AasMetadataResponseError"))
                .format(new Object[] {302}), error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void attestationResponseIsRead(boolean metadata) throws Exception {
        String body = "{\"keys\":[]}";
        assertEquals(body, exchange("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
                + body.length() + "\r\nConnection: close\r\n\r\n" + body, metadata));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectedResponseDisconnects(boolean metadata) throws Exception {
        HttpURLConnection connection = mock(HttpURLConnection.class);
        when(connection.getResponseCode()).thenReturn(500);
        URL url = connectionUrl(connection);

        assertThrows(IOException.class, () -> readDocument(url, metadata));
        verify(connection).setInstanceFollowRedirects(false);
        verify(connection).disconnect();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void successfulResponseClosesStreamAndDisconnects(boolean metadata) throws Exception {
        HttpURLConnection connection = mock(HttpURLConnection.class);
        InputStream stream = mock(InputStream.class);
        when(connection.getResponseCode()).thenReturn(200);
        when(connection.getInputStream()).thenReturn(stream);
        when(stream.read(any(byte[].class))).thenReturn(-1);

        assertEquals("", readDocument(connectionUrl(connection), metadata));
        verify(stream).close();
        verify(connection).disconnect();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedResponseReadClosesStreamAndDisconnects(boolean metadata) throws Exception {
        HttpURLConnection connection = mock(HttpURLConnection.class);
        InputStream stream = mock(InputStream.class);
        when(connection.getResponseCode()).thenReturn(200);
        when(connection.getInputStream()).thenReturn(stream);
        when(stream.read(any(byte[].class))).thenThrow(new IOException("read failed"));

        assertThrows(IOException.class, () -> readDocument(connectionUrl(connection), metadata));
        verify(stream).close();
        verify(connection).disconnect();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void responseCodeFailureDisconnects(boolean metadata) throws Exception {
        HttpURLConnection connection = mock(HttpURLConnection.class);
        when(connection.getResponseCode()).thenThrow(new IOException("response failed"));

        assertThrows(IOException.class, () -> readDocument(connectionUrl(connection), metadata));
        verify(connection).disconnect();
    }

    private static void assertJwksUriError(JsonElement jwksUri) {
        SQLServerException exception = assertThrows(SQLServerException.class,
                () -> AASAttestationResponse.getTrustedJwksUrl(jwksUri, ATTESTATION_URL));
        assertEquals(SQLServerResource.getResource("R_AasJwksUriError"), exception.getMessage());
    }

    private static String readDocument(URL url, boolean metadata) throws IOException {
        return metadata ? AASAttestationResponse.readAttestationMetadata(url) : AASAttestationResponse.readJwks(url);
    }

    private static URL connectionUrl(HttpURLConnection connection) throws IOException {
        return new URL(null, "http://localhost/test", new URLStreamHandler() {
            @Override
            protected URLConnection openConnection(URL url) {
                return connection;
            }
        });
    }

    private static String exchange(String response, boolean metadata) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor(task -> {
            Thread thread = new Thread(task);
            thread.setDaemon(true);
            return thread;
        });
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(3000);
            Future<?> responder = executor.submit(() -> {
                try (Socket socket = server.accept()) {
                    socket.setSoTimeout(3000);
                    BufferedReader request = new BufferedReader(
                            new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
                    String line;
                    while (null != (line = request.readLine()) && !line.isEmpty()) {
                        // Consume the request headers.
                    }
                    OutputStream out = socket.getOutputStream();
                    out.write(response.getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                }
                return null;
            });
            URL localUrl = new URL("http", server.getInetAddress().getHostAddress(), server.getLocalPort(), "/test");
            URL url = new URL(null, localUrl.toExternalForm(), new URLStreamHandler() {
                @Override
                protected URLConnection openConnection(URL requestUrl) throws IOException {
                    URLConnection connection = localUrl.openConnection();
                    connection.setConnectTimeout(3000);
                    connection.setReadTimeout(3000);
                    return connection;
                }
            });
            try {
                return readDocument(url, metadata);
            } finally {
                responder.get(5, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @SuppressWarnings("unchecked")
    private static void cacheSigningCertificate() throws Exception {
        JsonObject key = new JsonObject();
        key.addProperty("kid", KEY_ID);
        JsonArray certificates = new JsonArray();
        certificates.add(Base64.getEncoder().encodeToString(signingCertificate.getEncoded()));
        key.add("x5c", certificates);
        JsonArray keys = new JsonArray();
        keys.add(key);

        Field cacheField = AASAttestationResponse.class.getDeclaredField("certificateCache");
        cacheField.setAccessible(true);
        certificateCache = (ConcurrentHashMap<String, JWTCertificateEntry>) cacheField.get(null);
        previousCertificateEntry = certificateCache.put(ATTESTATION_URL, new JWTCertificateEntry(keys));
    }

    private static String createSignedToken(JsonObject claims) throws Exception {
        JsonObject header = new JsonObject();
        header.addProperty("alg", "RS256");
        header.addProperty("kid", KEY_ID);
        String encodedHeader = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(header.toString().getBytes(StandardCharsets.UTF_8));
        String encodedClaims = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(claims.toString().getBytes(StandardCharsets.UTF_8));
        String signingInput = encodedHeader + "." + encodedClaims;

        Signature signature = Signature.getInstance("SHA256withRSA");
        signature.initSign(signingKey);
        signature.update(signingInput.getBytes(StandardCharsets.UTF_8));
        return signingInput + "." + Base64.getUrlEncoder().withoutPadding().encodeToString(signature.sign());
    }

    private static void validateSignedClaims(JsonObject claims, int enclaveType) throws Exception {
        AASAttestationResponse response = createResponse(enclaveType, createSignedToken(claims));
        response.validateToken(ATTESTATION_URL, NONCE);
    }

    private static AASAttestationResponse createResponse(int enclaveType, String tokenValue) throws SQLServerException {
        byte[] token = tokenValue.getBytes(StandardCharsets.UTF_8);
        int responseLength = 36 + ENCLAVE_PUBLIC_KEY.length + token.length;
        ByteBuffer response = ByteBuffer.allocate(responseLength).order(ByteOrder.LITTLE_ENDIAN);
        response.putInt(responseLength);
        response.putInt(ENCLAVE_PUBLIC_KEY.length);
        response.putInt(token.length);
        response.putInt(enclaveType);
        response.put(ENCLAVE_PUBLIC_KEY);
        response.put(token);
        response.putInt(8);
        response.put(new byte[8]);
        response.putInt(0);
        response.putInt(0);
        return new AASAttestationResponse(response.array());
    }

    private static void assertClaimError(JsonObject claims, String resourceKey) {
        SQLServerException exception = assertThrows(SQLServerException.class, () -> validateSignedClaims(claims, 2));
        assertTrue(exception.getMessage().matches(TestUtils.formatErrorMsg(resourceKey)));
    }

    private static void assertTokenError(AASAttestationResponse response) {
        SQLServerException exception = assertThrows(SQLServerException.class,
                () -> response.validateToken(ATTESTATION_URL, NONCE));
        assertTrue(exception.getMessage().matches(TestUtils.formatErrorMsg("R_AasJWTError")));
    }
}
