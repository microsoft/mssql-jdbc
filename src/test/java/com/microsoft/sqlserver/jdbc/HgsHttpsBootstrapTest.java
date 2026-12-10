/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.Date;
import java.util.concurrent.atomic.AtomicInteger;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.TrustManagerFactory;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;


/**
 * Exercises the signing-certificate transport against a loopback HTTPS service without changing JVM-wide TLS defaults.
 */
class HgsHttpsBootstrapTest {
    @Test
    void acceptsTrustedEndpointWithMatchingHostname() throws Exception {
        try (LocalHgs hgs = new LocalHgs()) {
            assertArrayEquals(new byte[] {1, 2, -1},
                    SQLServerVSMEnclaveProvider.readSigningCertificates(hgs.connection("localhost", true)));
            assertEquals(1, hgs.requests.get());
        }
    }

    @Test
    void rejectsUntrustedEndpointWithoutReadingResponse() throws Exception {
        try (LocalHgs hgs = new LocalHgs()) {
            assertThrows(SSLHandshakeException.class,
                    () -> SQLServerVSMEnclaveProvider.readSigningCertificates(hgs.connection("localhost", false)));
            assertEquals(0, hgs.requests.get());
        }
    }

    @Test
    void rejectsHostnameMismatchWithoutReadingResponse() throws Exception {
        try (LocalHgs hgs = new LocalHgs()) {
            // The test certificate permits localhost only, not its numeric address.
            assertThrows(SSLHandshakeException.class,
                    () -> SQLServerVSMEnclaveProvider.readSigningCertificates(hgs.connection("127.0.0.1", true)));
            assertEquals(0, hgs.requests.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"https", "http"})
    void doesNotFollowRedirects(String scheme) throws Exception {
        try (LocalHgs hgs = new LocalHgs()) {
            hgs.redirect = scheme + "://localhost:" + hgs.server.getAddress().getPort() + "/redirect-target";
            assertThrows(IOException.class,
                    () -> SQLServerVSMEnclaveProvider.readSigningCertificates(hgs.connection("localhost", true)));
            assertEquals(1, hgs.requests.get());
        }
    }

    private static final class LocalHgs implements AutoCloseable {
        final HttpsServer server;
        final SSLContext client;
        final AtomicInteger requests = new AtomicInteger();
        volatile String redirect;

        LocalHgs() throws Exception {
            KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(2048);
            KeyPair key = generator.generateKeyPair();
            X500Name subject = new X500Name("CN=localhost");
            JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(subject, BigInteger.ONE,
                    Date.from(Instant.now().minusSeconds(60)), Date.from(Instant.now().plusSeconds(3600)), subject,
                    key.getPublic());
            builder.addExtension(Extension.subjectAlternativeName, false,
                    new GeneralNames(new GeneralName(GeneralName.dNSName, "localhost")));
            X509Certificate certificate = new JcaX509CertificateConverter().getCertificate(
                    builder.build(new JcaContentSignerBuilder("SHA256withRSA").build(key.getPrivate())));
            char[] password = java.util.UUID.randomUUID().toString().toCharArray();
            KeyStore keys = KeyStore.getInstance("PKCS12");
            keys.load(null, null);
            keys.setKeyEntry("endpoint", key.getPrivate(), password,
                    new java.security.cert.Certificate[] {certificate});
            KeyManagerFactory managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            managers.init(keys, password);
            SSLContext endpoint = SSLContext.getInstance("TLS");
            endpoint.init(managers.getKeyManagers(), null, null);
            KeyStore trusted = KeyStore.getInstance("PKCS12");
            trusted.load(null, null);
            trusted.setCertificateEntry("endpoint", certificate);
            TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(trusted);
            client = SSLContext.getInstance("TLS");
            client.init(null, trust.getTrustManagers(), null);
            server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(endpoint));
            server.createContext("/", exchange -> {
                requests.incrementAndGet();
                try {
                    if (null != redirect) {
                        exchange.getResponseHeaders().set("Location", redirect);
                        exchange.sendResponseHeaders(302, -1);
                    } else {
                        byte[] body = "[1,2,255]".getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, 0);
                        exchange.getResponseBody().write(body);
                    }
                } finally {
                    exchange.close();
                }
            });
            server.start();
        }

        HttpsURLConnection connection(String host, boolean trustEndpoint) throws Exception {
            HttpsURLConnection connection = (HttpsURLConnection) new URL(
                    "https://" + host + ":" + server.getAddress().getPort() + "/signingCertificates").openConnection();
            if (trustEndpoint) {
                connection.setSSLSocketFactory(client.getSocketFactory());
            }
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(5000);
            return connection;
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
