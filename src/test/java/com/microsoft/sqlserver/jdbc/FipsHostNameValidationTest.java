/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.cert.X509Certificate;
import java.sql.SQLException;
import java.text.MessageFormat;
import java.util.Date;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLException;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;


/**
 * Verifies that the server name in the certificate is validated when {@code fips=true}. Uses a loopback mock server
 * that answers PRELOGIN with ENCRYPT_ON and performs the TDS-encapsulated TLS handshake, so no SQL Server is needed.
 */
public class FipsHostNameValidationTest {

    private static final String STORE_PASSWORD = "changeit";
    private static final String HOST = "localhost";
    private static final AtomicLong SERIAL = new AtomicLong(System.currentTimeMillis());

    @TempDir
    static Path tempDir;

    private static KeyPair caKeyPair;
    private static X509Certificate caCert;
    private static String trustStorePath;

    @BeforeAll
    static void setUpCertificates() throws Exception {
        caKeyPair = generateKeyPair();
        caCert = createCertificate("CN=FIPS Test CA", caKeyPair.getPublic(), null, caKeyPair.getPrivate(), null);

        KeyStore trustStore = KeyStore.getInstance("PKCS12");
        trustStore.load(null, null);
        trustStore.setCertificateEntry("ca", caCert);
        Path path = tempDir.resolve("truststore.p12");
        try (OutputStream os = Files.newOutputStream(path)) {
            trustStore.store(os, STORE_PASSWORD.toCharArray());
        }
        trustStorePath = path.toString();
    }

    @Test
    public void testMismatchedHostNameIsRejected() throws Exception {
        try (MockTlsServer server = new MockTlsServer("unrelated.example.test")) {
            assertSslRejected(server, HOST, connect(server, null));
        }
    }

    @Test
    public void testMatchingHostNameIsAccepted() throws Exception {
        try (MockTlsServer server = new MockTlsServer(HOST)) {
            assertHandshakeAccepted(server, connect(server, null));
        }
    }

    @Test
    public void testHostNameInCertificateIsHonored() throws Exception {
        try (MockTlsServer server = new MockTlsServer("unrelated.example.test")) {
            assertSslRejected(server, "custom-sql.example.test", connect(server, "custom-sql.example.test"));
        }
        // Mixed case verifies the expected name is compared case-insensitively.
        try (MockTlsServer server = new MockTlsServer("custom-sql.example.test")) {
            assertHandshakeAccepted(server, connect(server, "Custom-SQL.Example.Test"));
        }
    }

    @Test
    public void testEmptyHostNameInCertificateFallsBackToHost() throws Exception {
        try (MockTlsServer server = new MockTlsServer("unrelated.example.test")) {
            assertSslRejected(server, HOST, connect(server, ""));
        }
    }

    private static void assertSslRejected(MockTlsServer server, String expectedName, SQLException e) {
        String certNameError = MessageFormat.format(SQLServerException.getErrString("R_certNameFailed"),
                expectedName.toLowerCase(Locale.ENGLISH), "unrelated.example.test");
        assertTrue(e.getMessage().contains(certNameError), e.getMessage());
        assertFalse(server.applicationDataReceived.get(), "No data may be sent after a rejected handshake");
    }

    private static void assertHandshakeAccepted(MockTlsServer server, SQLException e) {
        // The mock server closes the connection after the handshake, so the connection itself still fails.
        assertFalse(e.getMessage().contains(SQLServerException.getErrString("R_certNameFailed").split("\"")[0]),
                e.getMessage());
        assertTrue(server.handshakeCompleted.get(), "TLS handshake should complete");
        assertTrue(server.applicationDataReceived.get(), "Login should be sent after a valid handshake");
    }

    private static SQLException connect(MockTlsServer server, String hostNameInCertificate) {
        Properties props = new Properties();
        props.setProperty("encrypt", "true");
        props.setProperty("trustServerCertificate", "false");
        props.setProperty("fips", "true");
        props.setProperty("trustStore", trustStorePath);
        props.setProperty("trustStoreType", "PKCS12");
        props.setProperty("trustStorePassword", STORE_PASSWORD);
        props.setProperty("user", "testUser");
        props.setProperty("password", "testPassword");
        props.setProperty("loginTimeout", "5");
        if (null != hostNameInCertificate) {
            props.setProperty("hostNameInCertificate", hostNameInCertificate);
        }
        String url = "jdbc:sqlserver://" + HOST + ":" + server.port();
        return assertThrows(SQLException.class, () -> new SQLServerDriver().connect(url, props).close());
    }

    private static KeyPair generateKeyPair() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        return generator.generateKeyPair();
    }

    private static X509Certificate createCertificate(String subject, PublicKey publicKey, X509Certificate issuer,
            PrivateKey issuerKey, String dnsName) throws Exception {
        X500Name issuerName = (null == issuer) ? new X500Name(subject)
                                               : X500Name.getInstance(issuer.getSubjectX500Principal().getEncoded());
        long now = System.currentTimeMillis();
        JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(issuerName,
                BigInteger.valueOf(SERIAL.incrementAndGet()), new Date(now - 86_400_000L),
                new Date(now + 86_400_000L), new X500Name(subject), publicKey);
        if (null == dnsName) {
            builder.addExtension(Extension.basicConstraints, true, new BasicConstraints(true));
        } else {
            builder.addExtension(Extension.subjectAlternativeName, false,
                    new GeneralNames(new GeneralName(GeneralName.dNSName, dnsName)));
        }
        return new JcaX509CertificateConverter()
                .getCertificate(builder.build(new JcaContentSignerBuilder("SHA256withRSA").build(issuerKey)));
    }

    /**
     * Loopback server that answers PRELOGIN with ENCRYPT_ON, performs the TLS handshake encapsulated in TDS PRELOGIN
     * packets, and records whether the handshake completed and whether the client sent data afterwards.
     */
    private static final class MockTlsServer implements AutoCloseable {
        final AtomicBoolean handshakeCompleted = new AtomicBoolean();
        final AtomicBoolean applicationDataReceived = new AtomicBoolean();
        private final SSLContext sslContext;
        private final ServerSocket serverSocket;

        MockTlsServer(String certificateDnsName) throws Exception {
            KeyPair serverKeyPair = generateKeyPair();
            X509Certificate serverCert = createCertificate("CN=" + certificateDnsName, serverKeyPair.getPublic(),
                    caCert, caKeyPair.getPrivate(), certificateDnsName);

            KeyStore keyStore = KeyStore.getInstance("PKCS12");
            keyStore.load(null, null);
            keyStore.setKeyEntry("server", serverKeyPair.getPrivate(), STORE_PASSWORD.toCharArray(),
                    new X509Certificate[] {serverCert, caCert});
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keyStore, STORE_PASSWORD.toCharArray());
            sslContext = SSLContext.getInstance("TLSv1.2");
            sslContext.init(kmf.getKeyManagers(), null, null);

            serverSocket = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
            Thread acceptThread = new Thread(this::acceptLoop, "FipsMockTlsServer-" + port());
            acceptThread.setDaemon(true);
            acceptThread.start();
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        private void acceptLoop() {
            while (!serverSocket.isClosed()) {
                try {
                    Socket socket = serverSocket.accept();
                    Thread t = new Thread(() -> handle(socket), "FipsMockTlsSession-" + port());
                    t.setDaemon(true);
                    t.start();
                } catch (IOException e) {
                    return;
                }
            }
        }

        private void handle(Socket socket) {
            try (Socket s = socket; DataInputStream in = new DataInputStream(s.getInputStream());
                    OutputStream out = s.getOutputStream()) {
                readMessage(in);
                writeMessage(out, TDS.PKT_REPLY, preloginResponse());

                SSLEngine engine = sslContext.createSSLEngine();
                engine.setUseClientMode(false);
                engine.setEnabledProtocols(new String[] {"TLSv1.2"});
                handshake(engine, in, out);
                handshakeCompleted.set(true);

                // After the handshake the client switches to raw TLS records and sends LOGIN7.
                if (-1 != in.read()) {
                    applicationDataReceived.set(true);
                }
            } catch (IOException e) {
                // Client aborted the connection
            }
        }

        private static void handshake(SSLEngine engine, DataInputStream in, OutputStream out) throws IOException {
            ByteBuffer netIn = ByteBuffer.allocate(0);
            ByteBuffer appIn = ByteBuffer.allocate(engine.getSession().getApplicationBufferSize());
            ByteBuffer netOut = ByteBuffer.allocate(engine.getSession().getPacketBufferSize());
            ByteArrayOutputStream pending = new ByteArrayOutputStream();

            engine.beginHandshake();
            HandshakeStatus status = engine.getHandshakeStatus();
            while (HandshakeStatus.FINISHED != status && HandshakeStatus.NOT_HANDSHAKING != status) {
                SSLEngineResult result;
                switch (status) {
                    case NEED_TASK:
                        Runnable task;
                        while (null != (task = engine.getDelegatedTask())) {
                            task.run();
                        }
                        status = engine.getHandshakeStatus();
                        break;
                    case NEED_WRAP:
                        netOut.clear();
                        result = engine.wrap(ByteBuffer.allocate(0), netOut);
                        checkNotClosed(result);
                        pending.write(netOut.array(), 0, netOut.position());
                        status = result.getHandshakeStatus();
                        if (HandshakeStatus.NEED_WRAP != status) {
                            writeMessage(out, TDS.PKT_PRELOGIN, pending.toByteArray());
                            pending.reset();
                        }
                        break;
                    case NEED_UNWRAP:
                        if (!netIn.hasRemaining()) {
                            netIn = append(netIn, readMessage(in));
                        }
                        result = engine.unwrap(netIn, appIn);
                        checkNotClosed(result);
                        if (SSLEngineResult.Status.BUFFER_UNDERFLOW == result.getStatus()) {
                            netIn = append(netIn, readMessage(in));
                        }
                        status = result.getHandshakeStatus();
                        break;
                    default:
                        throw new SSLException("Unexpected handshake status " + status);
                }
            }
        }

        private static void checkNotClosed(SSLEngineResult result) throws SSLException {
            if (SSLEngineResult.Status.CLOSED == result.getStatus()) {
                throw new SSLException("TLS engine closed during handshake");
            }
        }

        private static ByteBuffer append(ByteBuffer buffer, byte[] data) {
            ByteBuffer combined = ByteBuffer.allocate(buffer.remaining() + data.length);
            combined.put(buffer).put(data).flip();
            return combined;
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
        }
    }

    private static byte[] readMessage(DataInputStream in) throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        while (true) {
            byte[] header = new byte[8];
            in.readFully(header);
            int length = ((header[2] & 0xFF) << 8) | (header[3] & 0xFF);
            byte[] body = new byte[length - 8];
            in.readFully(body);
            payload.write(body, 0, body.length);
            if (0 != (header[1] & TDS.STATUS_BIT_EOM)) {
                return payload.toByteArray();
            }
        }
    }

    private static void writeMessage(OutputStream out, byte type, byte[] payload) throws IOException {
        // Stay within the 4096-byte packet size used before login.
        int maxPayload = 4096 - 8;
        int offset = 0;
        byte packetId = 1;
        do {
            int chunk = Math.min(maxPayload, payload.length - offset);
            int length = chunk + 8;
            byte[] packet = new byte[length];
            packet[0] = type;
            packet[1] = (offset + chunk == payload.length) ? TDS.STATUS_BIT_EOM : 0;
            packet[2] = (byte) (length >> 8);
            packet[3] = (byte) length;
            packet[6] = packetId++;
            System.arraycopy(payload, offset, packet, 8, chunk);
            out.write(packet);
            offset += chunk;
        } while (offset < payload.length);
        out.flush();
    }

    private static byte[] preloginResponse() {
        // VERSION and ENCRYPTION options followed by the terminator; offsets are relative to the payload start.
        return new byte[] {TDS.B_PRELOGIN_OPTION_VERSION, 0, 11, 0, 6, TDS.B_PRELOGIN_OPTION_ENCRYPTION, 0, 17, 0, 1,
                TDS.B_PRELOGIN_OPTION_TERMINATOR, 16, 0, 0, 0, 0, 0, TDS.ENCRYPT_ON};
    }
}
