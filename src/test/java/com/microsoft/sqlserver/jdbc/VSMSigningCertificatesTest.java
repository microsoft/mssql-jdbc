/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;


class VSMSigningCertificatesTest {
    private static final String CERTIFICATES = "[48,130,1,255,0]";
    private static final byte[] EXPECTED = {48, (byte) 130, 1, (byte) 255, 0};

    @Test
    void completeResponseIsParsed() throws IOException {
        assertArrayEquals(EXPECTED, SQLServerVSMEnclaveProvider.readSigningCertificates(stream(CERTIFICATES)));
    }

    @Test
    void whitespaceIsAccepted() throws IOException {
        assertArrayEquals(EXPECTED,
                SQLServerVSMEnclaveProvider.readSigningCertificates(stream(" [ 48, 130 ,1,\n255, 0 ]\r\n")));
    }

    @Test
    void responseDeliveredInChunksIsReadCompletely() throws IOException {
        InputStream chunked = new ByteArrayInputStream(CERTIFICATES.getBytes(StandardCharsets.US_ASCII)) {
            @Override
            public synchronized int available() {
                return 0;
            }

            @Override
            public synchronized int read(byte[] b, int off, int len) {
                return super.read(b, off, Math.min(len, 1));
            }
        };

        assertArrayEquals(EXPECTED, SQLServerVSMEnclaveProvider.readSigningCertificates(chunked));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "[", "[48,130", "48,130]", "[]", "[48,,130]", "[48,130,]", "[256]", "[-1]",
            "[abc]", "{\"certs\":[48]}", "[\"48\"]", "[+1]", "[01]", "[-0]", "[1.0]", "[1e0]", "[0] [1]",
            "[0]x", "[true]", "[null]", "[0] /*comment*/", "[999999999999999999999999999999]"})
    void incompleteOrMalformedResponseIsRejected(String response) {
        assertInvalid(stream(response));
    }

    @Test
    void inputReadFailureIsPropagated() {
        IOException expected = new IOException("read failed");
        InputStream failing = new InputStream() {
            @Override
            public int read() throws IOException {
                throw expected;
            }
        };

        assertEquals(expected, assertThrows(IOException.class,
                () -> SQLServerVSMEnclaveProvider.readSigningCertificates(failing)));
    }

    @Test
    void incompleteCertificateBytesAreRejectedBeforeCaching() throws Exception {
        Field fixture = EnclavePackageTest.class.getDeclaredField("healthReportCertificate");
        fixture.setAccessible(true);
        VSMAttestationResponse attestation = new VSMAttestationResponse((byte[]) fixture.get(null));
        SQLServerVSMEnclaveProvider provider = new SQLServerVSMEnclaveProvider();
        Field responseField = SQLServerVSMEnclaveProvider.class.getDeclaredField("hgsResponse");
        responseField.setAccessible(true);
        responseField.set(provider, attestation);
        Field urlField = SQLServerVSMEnclaveProvider.class.getDeclaredField("attestationUrl");
        urlField.setAccessible(true);
        Field cacheField = SQLServerVSMEnclaveProvider.class.getDeclaredField("certificateCache");
        cacheField.setAccessible(true);
        Map<?, ?> cache = (Map<?, ?>) cacheField.get(null);
        Method getCertificates = SQLServerVSMEnclaveProvider.class.getDeclaredMethod("getAttestationCertificates");
        getCertificates.setAccessible(true);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"))) {
            server.setSoTimeout(5000);
            String url = "http://" + server.getInetAddress().getHostAddress() + ":" + server.getLocalPort();
            urlField.set(provider, url);
            Future<?> responder = executor.submit(() -> {
                try (Socket client = server.accept()) {
                    client.setSoTimeout(5000);
                    BufferedReader request = new BufferedReader(
                            new InputStreamReader(client.getInputStream(), StandardCharsets.US_ASCII));
                    String line;
                    while (null != (line = request.readLine()) && !line.isEmpty()) {
                        // Consume request headers before sending the response.
                    }
                    client.getOutputStream().write(("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n"
                            + "Connection: close\r\n\r\n[48,130,1]").getBytes(StandardCharsets.US_ASCII));
                    client.getOutputStream().flush();
                }
                return null;
            });

            InvocationTargetException error = assertThrows(InvocationTargetException.class,
                    () -> getCertificates.invoke(provider));
            assertTrue(error.getCause() instanceof SQLServerException);
            assertFalse(cache.containsKey(url));
            responder.get(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void largeResponseIsParsed() throws IOException {
        int count = 400_000;
        StringBuilder response = new StringBuilder(count * 4).append('[');
        for (int i = 0; i < count; i++) {
            response.append(i > 0 ? "," : "").append(255);
        }
        response.append(']');

        byte[] certificates = SQLServerVSMEnclaveProvider.readSigningCertificates(stream(response.toString()));

        assertEquals(count, certificates.length);
        assertEquals((byte) 255, certificates[count - 1]);
    }

    private static void assertInvalid(InputStream response) {
        IOException error = assertThrows(IOException.class,
                () -> SQLServerVSMEnclaveProvider.readSigningCertificates(response));
        assertEquals(SQLServerException.getErrString("R_AttestationSigningCertificatesError"), error.getMessage());
    }

    private static InputStream stream(String response) {
        return new ByteArrayInputStream(response.getBytes(StandardCharsets.US_ASCII));
    }
}
