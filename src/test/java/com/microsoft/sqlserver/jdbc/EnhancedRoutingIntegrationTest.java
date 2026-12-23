/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.microsoft.sqlserver.testframework.Constants;


/**
 * Tests for Enhanced Routing (TDS Feature 0x0F / ENVCHANGE 0x21).
 */
@Tag(Constants.enhancedRouting)
public class EnhancedRoutingIntegrationTest {

    @Nested
    @DisplayName("Mocked Protocol Tests")
    class MockedProtocolTests {

        private SQLServerConnection conn;

        @BeforeEach
        void setUp() throws Exception {
            conn = new SQLServerConnection("UnitTest");
        }

        @Test
        @DisplayName("onFeatureExtAck throws with exact error message for invalid ack data")
        void testFeatureAckInvalidDataThrowsWithMessage() {
            String expectedMessage = "Enhanced routing feature extension ack should contain exactly 1 byte of data.";

            // Empty data — 0 bytes instead of 1
            SQLServerException emptyEx = assertThrows(SQLServerException.class,
                    () -> invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, new byte[]{}));
            assertEquals(expectedMessage, emptyEx.getMessage(),
                    "Empty ack data must throw with exact error message");

            // Extra data — 2 bytes instead of 1
            SQLServerException extraEx = assertThrows(SQLServerException.class,
                    () -> invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, new byte[]{1, 0}));
            assertEquals(expectedMessage, extraEx.getMessage(),
                    "Extra ack data must throw with exact error message");
        }

        
        @Test
        @DisplayName("Feature negotiation: ack disabled [0] sets flag false, ack enabled [1] sets flag true")
        void testFeatureNegotiationEnabledVsDisabled() throws Exception {
            // Fresh connection — default is false
            assertFalse(conn.getServerSupportsEnhancedRouting(),
                    "Default flag value must be false before any ack");

            // Ack disabled
            invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, new byte[]{0});
            assertFalse(conn.getServerSupportsEnhancedRouting(),
                    "Ack with data[0]=0 must leave flag false");

            // Ack enabled
            invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, new byte[]{1});
            assertTrue(conn.getServerSupportsEnhancedRouting(),
                    "Ack with data[0]=1 must set flag true");
        }

        @Test
        @DisplayName("onFeatureExtAck filters non-DNS/non-enhancedRouting features when routingInfo is set")
        void testFeatureAckFilterDuringRouting() throws Exception {
            setRoutingInfo(conn, new ServerPortPlaceHolder("routed-server", 1433, null, "mydb", false));

            // FEDAUTH ack should be silently skipped (no exception) because routingInfo != null
            // and featureId is neither DNS_CACHING nor ENHANCED_ROUTING
            invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_FEDAUTH, new byte[]{});
        }

        @Test
        @DisplayName("getTokenName returns correct string for TDS_FEATURE_EXT_ENHANCEDROUTING")
        void testGetTokenName() {
            assertEquals("TDS_FEATURE_EXT_ENHANCEDROUTING (0x0F)",
                    TDS.getTokenName(TDS.TDS_FEATURE_EXT_ENHANCEDROUTING));
        }

        /**
         * Ack enhanced routing, inject ENVCHANGE 21, call login() via reflection.
         * Verifies login() follows the pending route and sets currentConnectPlaceHolder.
         */
        @Test
        @DisplayName("Enhanced routing acked — login() accepts routing to different server and database")
        void testRoutedConnectionViaLogin() throws Exception {
            String originalDatabase = "OriginalDB";
            String routedDatabase = "RoutedReplicaDB";
            String routedServer = "routed-replica.database.windows.net";
            int routedPort = 1433;

            // Client initially connected to OriginalDB
            setupActiveConnectionProperties(conn);
            Properties props = getActiveConnectionProperties(conn);
            props.setProperty(SQLServerDriverStringProperty.DATABASE_NAME.toString(), originalDatabase);

            // Server acks enhanced routing during feature negotiation
            invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, new byte[]{1});
            assertTrue(conn.getServerSupportsEnhancedRouting(), "Feature must be acked");

            // Server sends ENVCHANGE 21 routing client to a different database
            TDSReader tdsReader = createTdsReaderWithEnvChange(conn, 21, routedServer, routedPort, routedDatabase);
            conn.processEnvChange(tdsReader);

            // Invoke actual login() — the pending route is consumed in production code
            ServerPortPlaceHolder routingTarget = invokeLoginAndGetRoutingTarget(conn);

            // login() accepted the routing — currentConnectPlaceHolder has the routed target
            assertNotNull(routingTarget,
                    "login() must follow routingInfo when server acked enhanced routing");
            assertEquals(routedServer, routingTarget.getServerName(),
                    "Driver must reconnect to the routed server");
            assertEquals(routedPort, routingTarget.getPortNumber(),
                    "Driver must reconnect to the routed port");
            assertEquals(routedDatabase, routingTarget.getDatabaseName(),
                    "Login7 must use routed database, not original");

            // routingInfo consumed by login()
            assertNull(getRoutingInfo(conn),
                    "routingInfo must be consumed after login() follows it");
        }

        @Test
        @DisplayName("Legacy ENVCHANGE 20 → routing info carries server and port but no database name")
        void testFullFlowLegacyRoutingNoDatabaseName() throws Exception {
            setupActiveConnectionProperties(conn);

            TDSReader tdsReader = createTdsReaderWithEnvChange(conn, 20,
                    "routed-server.database.windows.net", 1433, null);
            conn.processEnvChange(tdsReader);

            ServerPortPlaceHolder routing = getRoutingInfo(conn);
            assertNotNull(routing, "processEnvChange must set routingInfo for legacy routing");
            assertEquals("routed-server.database.windows.net", routing.getServerName());
            assertEquals(1433, routing.getPortNumber());
            assertNull(routing.getDatabaseName(), "Legacy ENVCHANGE 20 must not carry a database name");
        }

        @Test
        @DisplayName("ENVCHANGE 21 with port 0 throws invalid TDS")
        void testEnvChange21InvalidPort() throws Exception {
            setupActiveConnectionProperties(conn);
            invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, new byte[]{1});

            TDSReader tdsReader = createTdsReaderWithEnvChange(conn, 21, "routed-server", 0, "SomeDB");
            assertThrows(SQLServerException.class, () -> conn.processEnvChange(tdsReader),
                    "Port 0 in ENVCHANGE 21 must throw");
        }

        @Test
        @DisplayName("ENVCHANGE 21 with database name length 0 throws invalid enhanced routing info")
        void testEnvChange21EmptyDatabaseName() throws Exception {
            setupActiveConnectionProperties(conn);
            invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, new byte[]{1});

            // Craft bytes with dbNameLength=0 (invalid for enhanced routing)
            TDSReader tdsReader = createTdsReaderWithEnvChange21EmptyDb(conn, "routed-server", 1433);
            assertThrows(SQLServerException.class, () -> conn.processEnvChange(tdsReader),
                    "Empty database name in ENVCHANGE 21 must throw");
        }

        @Test
        @DisplayName("Enhanced routing updates hostNameInCertificate for same-domain routed server")
        void testHostNameInCertificateUpdatedOnRouting() throws Exception {
            setupActiveConnectionProperties(conn);
            invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, new byte[]{1});

            // Route to a server in the same *.database.windows.net domain
            String routedServer = "replica-xyz.database.windows.net";
            TDSReader tdsReader = createTdsReaderWithEnvChange(conn, 21, routedServer, 1433, "RoutedDB");
            conn.processEnvChange(tdsReader);

            Field propsField = SQLServerConnection.class.getDeclaredField("activeConnectionProperties");
            propsField.setAccessible(true);
            Properties props = (Properties) propsField.get(conn);
            String updatedHostName = props.getProperty("hostNameInCertificate");

            // The wildcard should match the routed server's domain
            assertEquals("*.database.windows.net", updatedHostName,
                    "hostNameInCertificate must be updated to match routed server domain");
        }

        /** ENVCHANGE 21 arrives before ACK=1 in the same login response — route is kept. */
        @Test
        @DisplayName("ENVCHANGE 21 before ACK=1 — route validated against the ack from the same response")
        void testEnvChangeBeforeAckEnabled() throws Exception {
            setupActiveConnectionProperties(conn);

            TDSReader tdsReader = createTdsReaderWithEnvChange(conn, 21,
                    "routed.database.windows.net", 1433, "RoutedDB");
            conn.processEnvChange(tdsReader);
            // The ack follows the ENVCHANGE and must still be applied while routingInfo is pending
            invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, new byte[]{1});
            assertTrue(conn.getServerSupportsEnhancedRouting());

            conn.validateEnhancedRoutingAck();
            ServerPortPlaceHolder routing = getRoutingInfo(conn);
            assertNotNull(routing, "Acknowledged routing info must be kept");
            assertEquals("RoutedDB", routing.getDatabaseName());
        }

        /** No feature ack - enhanced routing info is rejected after the response is complete. */
        @Test
        @DisplayName("No feature ack - enhanced routing fails with a fatal protocol error")
        void testServerDoesNotRouteNoAck() throws Exception {
            setupActiveConnectionProperties(conn);
            assertFalse(conn.getServerSupportsEnhancedRouting());

            TDSReader tdsReader = createTdsReaderWithEnvChange(conn, 21,
                    "routed.database.windows.net", 1433, "RoutedDB");
            conn.processEnvChange(tdsReader);

            SQLServerException e = assertThrows(SQLServerException.class, () -> conn.validateEnhancedRoutingAck());
            assertTrue(e.getMessage().startsWith(SQLServerException.getErrString("R_enhancedRoutingNotAcknowledged")));
            assertEquals(SQLServerException.DRIVER_ERROR_INVALID_TDS, e.getDriverErrorCode());
            assertTrue(conn.isFatalError(e), "Unacknowledged enhanced routing must not be retried");
            assertNull(getRoutingInfo(conn));
        }

        /** ENVCHANGE 21 followed by ACK=0 is resolved after the response is complete. */
        @Test
        @DisplayName("Feature ack disabled - enhanced routing fails with a fatal protocol error")
        void testServerDoesNotRouteDisabled() throws Exception {
            setupActiveConnectionProperties(conn);

            TDSReader tdsReader = createTdsReaderWithEnvChange(conn, 21,
                    "routed.database.windows.net", 1433, "RoutedDB");
            conn.processEnvChange(tdsReader);
            invokeOnFeatureExtAck(conn, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, new byte[]{0});
            assertFalse(conn.getServerSupportsEnhancedRouting());

            SQLServerException e = assertThrows(SQLServerException.class, () -> conn.validateEnhancedRoutingAck());
            assertTrue(e.getMessage().startsWith(SQLServerException.getErrString("R_enhancedRoutingNotAcknowledged")));
            assertEquals(SQLServerException.DRIVER_ERROR_INVALID_TDS, e.getDriverErrorCode());
            assertTrue(conn.isFatalError(e));
            assertNull(getRoutingInfo(conn));
        }

        /** Legacy ENVCHANGE 20 does not depend on the enhanced routing ack. */
        @Test
        @DisplayName("Legacy ENVCHANGE 20 without enhanced routing ack is not rejected")
        void testLegacyRoutingNotValidatedAgainstAck() throws Exception {
            setupActiveConnectionProperties(conn);

            TDSReader tdsReader = createTdsReaderWithEnvChange(conn, 20,
                    "routed.database.windows.net", 1433, null);
            conn.processEnvChange(tdsReader);

            conn.validateEnhancedRoutingAck();
            assertNotNull(getRoutingInfo(conn));
        }

        // Helper methods

        /**
         * Calls login() via reflection. Reads {@code currentConnectPlaceHolder} afterward:
         * non-null means routing accepted, null means discarded.
         */
        private ServerPortPlaceHolder invokeLoginAndGetRoutingTarget(SQLServerConnection conn) throws Exception {
            // Reset the field so we can detect whether login() set it
            Field connectField = SQLServerConnection.class.getDeclaredField("currentConnectPlaceHolder");
            connectField.setAccessible(true);
            connectField.set(conn, null);

            Method loginMethod = SQLServerConnection.class.getDeclaredMethod("login",
                    String.class, String.class, int.class, String.class,
                    FailoverInfo.class, int.class, long.class);
            loginMethod.setAccessible(true);

            try {
                loginMethod.invoke(conn, "localhost", null, 1433, null, null, 30, System.currentTimeMillis());
            } catch (java.lang.reflect.InvocationTargetException e) {
                // Both paths crash eventually — that's expected
            }

            // Read the field: non-null means routing was accepted, null means discarded
            return (ServerPortPlaceHolder) connectField.get(conn);
        }

        private Properties getActiveConnectionProperties(SQLServerConnection conn) throws Exception {
            Field f = SQLServerConnection.class.getDeclaredField("activeConnectionProperties");
            f.setAccessible(true);
            return (Properties) f.get(conn);
        }

        private void invokeOnFeatureExtAck(SQLServerConnection conn, byte featureId, byte[] data) throws Exception {
            Method m = SQLServerConnection.class.getDeclaredMethod("onFeatureExtAck", byte.class, byte[].class);
            m.setAccessible(true);
            try {
                m.invoke(conn, featureId, data);
            } catch (java.lang.reflect.InvocationTargetException e) {
                if (e.getCause() instanceof SQLServerException) {
                    throw (SQLServerException) e.getCause();
                }
                throw e;
            }
        }

        private void setRoutingInfo(SQLServerConnection conn, ServerPortPlaceHolder routing) throws Exception {
            Field f = SQLServerConnection.class.getDeclaredField("routingInfo");
            f.setAccessible(true);
            f.set(conn, routing);
        }

        private ServerPortPlaceHolder getRoutingInfo(SQLServerConnection conn) throws Exception {
            Field f = SQLServerConnection.class.getDeclaredField("routingInfo");
            f.setAccessible(true);
            return (ServerPortPlaceHolder) f.get(conn);
        }

        /** Initializes required fields on conn to avoid NPEs in processEnvChange/TDSReader. */
        private void setupActiveConnectionProperties(SQLServerConnection conn) throws Exception {
            Properties props = new Properties();
            props.setProperty("hostNameInCertificate", "*.database.windows.net");
            Field f = SQLServerConnection.class.getDeclaredField("activeConnectionProperties");
            f.setAccessible(true);
            f.set(conn, props);

            // TDSReader constructor calls isColumnEncryptionSettingEnabled() which needs this non-null
            Field ces = SQLServerConnection.class.getDeclaredField("columnEncryptionSetting");
            ces.setAccessible(true);
            ces.set(conn, "Disabled");
        }

        /** Crafts a TDS ENVCHANGE routing token (type 20 or 21) and returns a positioned TDSReader. */
        private TDSReader createTdsReaderWithEnvChange(SQLServerConnection conn,
                int envchange, String serverName, int port, String databaseName) throws Exception {

            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            byte[] serverBytes = serverName.getBytes(StandardCharsets.UTF_16LE);

            int routingDataLen = 1 + 2 + 2 + serverBytes.length;
            if (envchange == 21 && databaseName != null) {
                routingDataLen += 2 + databaseName.getBytes(StandardCharsets.UTF_16LE).length;
            }
            int envValueLength = 1 + 2 + routingDataLen + 1;

            buf.write(0xE3);                          // token type
            writeUShortLE(buf, envValueLength);        // envValueLength
            buf.write(envchange);                      // envchange type (20 or 21)
            writeUShortLE(buf, routingDataLen);         // routing data length
            buf.write(0);                              // protocol
            writeUShortLE(buf, port);                   // port
            writeUShortLE(buf, serverName.length());    // server name length (chars)
            buf.write(serverBytes);                    // server name (UTF-16LE)

            if (envchange == 21 && databaseName != null) {
                byte[] dbBytes = databaseName.getBytes(StandardCharsets.UTF_16LE);
                writeUShortLE(buf, databaseName.length());
                buf.write(dbBytes);
            }

            buf.write(0);  // old value length = 0

            byte[] payload = buf.toByteArray();

            // Inject crafted bytes into a TDSPacket → TDSReader
            TDSPacket packet = new TDSPacket(payload.length);
            System.arraycopy(payload, 0, packet.payload, 0, payload.length);
            packet.payloadLength = payload.length;

            return createTdsReader(conn, packet);
        }

        private TDSReader createTdsReader(SQLServerConnection conn, TDSPacket packet) throws Exception {
            java.lang.reflect.Constructor<TDSReader> ctor = TDSReader.class.getDeclaredConstructor(
                    TDSChannel.class, SQLServerConnection.class, TDSCommand.class);
            ctor.setAccessible(true);
            TDSReader reader = ctor.newInstance(null, conn, null);

            Field currentPacketField = TDSReader.class.getDeclaredField("currentPacket");
            currentPacketField.setAccessible(true);
            currentPacketField.set(reader, packet);

            Field offsetField = TDSReader.class.getDeclaredField("payloadOffset");
            offsetField.setAccessible(true);
            offsetField.set(reader, 0);

            return reader;
        }

        private void writeUShortLE(ByteArrayOutputStream buf, int value) {
            buf.write(value & 0xFF);
            buf.write((value >> 8) & 0xFF);
        }

        /** Crafts ENVCHANGE 21 with dbNameLength=0 to test empty database name rejection. */
        private TDSReader createTdsReaderWithEnvChange21EmptyDb(SQLServerConnection conn,
                String serverName, int port) throws Exception {

            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            byte[] serverBytes = serverName.getBytes(StandardCharsets.UTF_16LE);

            // routingDataLen includes: protocol(1) + port(2) + serverNameLen(2) + serverBytes + dbNameLen(2)
            int routingDataLen = 1 + 2 + 2 + serverBytes.length + 2;
            int envValueLength = 1 + 2 + routingDataLen + 1;

            buf.write(0xE3);
            writeUShortLE(buf, envValueLength);
            buf.write(21);                             // enhanced routing
            writeUShortLE(buf, routingDataLen);
            buf.write(0);                              // protocol
            writeUShortLE(buf, port);
            writeUShortLE(buf, serverName.length());
            buf.write(serverBytes);
            writeUShortLE(buf, 0);                     // dbNameLength = 0 (invalid)
            buf.write(0);                              // old value length = 0

            byte[] payload = buf.toByteArray();
            TDSPacket packet = new TDSPacket(payload.length);
            System.arraycopy(payload, 0, packet.payload, 0, payload.length);
            packet.payloadLength = payload.length;
            return createTdsReader(conn, packet);
        }
    }

    private static final String LOOPBACK = "127.0.0.1";
    private static final String ROUTED_DATABASE = "RoutedReplicaDB";

    @Test
    @DisplayName("ENVCHANGE 21 before ACK=1 in the same login response: client follows the route")
    void testRouteFollowedWhenAckFollowsEnvChange() throws Exception {
        try (MockTdsServer replica = new MockTdsServer(null, null);
                MockTdsServer gateway = new MockTdsServer(replica, (byte) 1)) {
            try (Connection c = DriverManager.getConnection(gateway.url())) {
                SQLServerConnection conn = c.unwrap(SQLServerConnection.class);

                assertEquals(1, gateway.logins.size(), "Gateway must receive exactly one login");
                assertEquals(1, replica.logins.size(), "Client must follow the route to the replica");
                assertEquals(ROUTED_DATABASE, replica.logins.get(0),
                        "Redirected LOGIN7 must use the database from the routing ENVCHANGE");

                // The replica does not acknowledge enhanced routing, so the gateway's ack must not be carried
                // into the redirected login.
                assertFalse(conn.getServerSupportsEnhancedRouting(),
                        "Enhanced routing ack from the gateway must not be carried into the redirected login");
            }
        }
    }

    @Test
    @DisplayName("Redirected login re-negotiates enhanced routing with the routed server")
    void testRoutedServerAckIsApplied() throws Exception {
        try (MockTdsServer replica = new MockTdsServer(null, (byte) 1);
                MockTdsServer gateway = new MockTdsServer(replica, (byte) 1)) {
            try (Connection c = DriverManager.getConnection(gateway.url())) {
                assertEquals(1, replica.logins.size());
                assertTrue(c.unwrap(SQLServerConnection.class).getServerSupportsEnhancedRouting());
            }
        }
    }

    @Test
    @DisplayName("ENVCHANGE 21 with ACK=0: fail once without following the route")
    void testRouteRejectedWhenAckDisabled() throws Exception {
        try (MockTdsServer replica = new MockTdsServer(null, null);
                MockTdsServer gateway = new MockTdsServer(replica, (byte) 0)) {
            assertUnacknowledgedRouteFails(gateway, replica);
        }
    }

    @Test
    @DisplayName("ENVCHANGE 21 without ACK: fail once without following the route")
    void testRouteRejectedWhenAckMissing() throws Exception {
        try (MockTdsServer replica = new MockTdsServer(null, null);
                MockTdsServer gateway = new MockTdsServer(replica, null)) {
            assertUnacknowledgedRouteFails(gateway, replica);
        }
    }

    private void assertUnacknowledgedRouteFails(MockTdsServer gateway, MockTdsServer replica) {
        SQLException e = assertThrows(SQLException.class, () -> DriverManager.getConnection(gateway.url()));
        assertTrue(e.getMessage().startsWith(SQLServerException.getErrString("R_enhancedRoutingNotAcknowledged")),
                "Unexpected error: " + e.getMessage());
        assertEquals(1, gateway.logins.size(), "Unacknowledged enhanced routing must not be retried");
        assertEquals(0, replica.logins.size(), "Unacknowledged enhanced routing must not be followed");
    }

    /**
     * Minimal TDS server. When {@code routeTo} is set it answers LOGIN7 with LOGINACK, ENVCHANGE 21 pointing at
     * {@code routeTo}, then the optional enhanced routing FEATUREEXTACK. Otherwise it completes the login normally.
     */
    private static final class MockTdsServer implements AutoCloseable {
        final List<String> logins = new CopyOnWriteArrayList<>();
        private final ServerSocket serverSocket;
        private final MockTdsServer routeTo;
        private final Byte enhancedRoutingAck;
        private final Thread acceptThread;

        MockTdsServer(MockTdsServer routeTo, Byte enhancedRoutingAck) throws IOException {
            this.routeTo = routeTo;
            this.enhancedRoutingAck = enhancedRoutingAck;
            this.serverSocket = new ServerSocket(0, 50, InetAddress.getByName(LOOPBACK));
            this.acceptThread = new Thread(this::acceptLoop, "MockTdsServer-" + port());
            this.acceptThread.setDaemon(true);
            this.acceptThread.start();
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        String url() {
            return "jdbc:sqlserver://" + LOOPBACK + ":" + port()
                    + ";encrypt=false;user=testUser;password=testPassword;databaseName=master;loginTimeout=15";
        }

        private void acceptLoop() {
            while (!serverSocket.isClosed()) {
                try {
                    Socket s = serverSocket.accept();
                    Thread t = new Thread(() -> handle(s), "MockTdsSession-" + port());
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
                while (true) {
                    int[] type = new int[1];
                    byte[] message = readMessage(in, type);
                    switch (type[0]) {
                        case TDS.PKT_PRELOGIN:
                            writePacket(out, preloginResponse());
                            break;
                        case TDS.PKT_LOGON70:
                            logins.add(readLogin7Database(message));
                            writePacket(out, loginResponse());
                            if (null != routeTo) {
                                return; // the gateway closes the connection after routing
                            }
                            break;
                        default:
                            writePacket(out, done());
                            break;
                    }
                }
            } catch (IOException e) {
                // client disconnected
            }
        }

        private byte[] loginResponse() {
            ByteArrayOutputStream b = new ByteArrayOutputStream();
            writeLoginAck(b);
            if (null != routeTo) {
                writeEnhancedRoutingEnvChange(b, routeTo.port(), ROUTED_DATABASE);
            }
            if (null != enhancedRoutingAck) {
                b.write(TDS.TDS_FEATURE_EXTENSION_ACK);
                b.write(TDS.TDS_FEATURE_EXT_ENHANCEDROUTING);
                writeIntLE(b, 1);
                b.write(enhancedRoutingAck);
                b.write(TDS.FEATURE_EXT_TERMINATOR);
            }
            write(b, done());
            return b.toByteArray();
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
        }
    }

    private static byte[] readMessage(DataInputStream in, int[] type) throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        while (true) {
            byte[] header = new byte[8];
            in.readFully(header);
            type[0] = header[0] & 0xFF;
            int length = ((header[2] & 0xFF) << 8) | (header[3] & 0xFF);
            byte[] body = new byte[length - 8];
            in.readFully(body);
            write(payload, body);
            if ((header[1] & TDS.STATUS_BIT_EOM) != 0) {
                return payload.toByteArray();
            }
        }
    }

    private static String readLogin7Database(byte[] login7) {
        int ib = readUShortLE(login7, 68);
        int cch = readUShortLE(login7, 70);
        return new String(login7, ib, cch * 2, StandardCharsets.UTF_16LE);
    }

    private static void writePacket(OutputStream out, byte[] payload) throws IOException {
        int length = payload.length + 8;
        byte[] packet = new byte[length];
        packet[0] = TDS.PKT_REPLY;
        packet[1] = TDS.STATUS_BIT_EOM;
        packet[2] = (byte) (length >> 8);
        packet[3] = (byte) length;
        packet[6] = 1;
        System.arraycopy(payload, 0, packet, 8, payload.length);
        out.write(packet);
        out.flush();
    }

    private static byte[] preloginResponse() {
        // VERSION and ENCRYPTION options followed by the terminator; offsets are relative to the payload start.
        return new byte[] {TDS.B_PRELOGIN_OPTION_VERSION, 0, 11, 0, 6, TDS.B_PRELOGIN_OPTION_ENCRYPTION, 0, 17, 0, 1,
                TDS.B_PRELOGIN_OPTION_TERMINATOR, 16, 0, 0, 0, 0, 0, TDS.ENCRYPT_NOT_SUP};
    }

    private static void writeLoginAck(ByteArrayOutputStream b) {
        byte[] progName = "MockTds".getBytes(StandardCharsets.UTF_16LE);
        int length = 1 + 4 + 1 + progName.length + 4;
        b.write(TDS.TDS_LOGIN_ACK);
        writeUShortLE(b, length);
        b.write(1); // interface: SQL
        b.write(0x74); // TDS 7.4, big-endian
        b.write(0x00);
        b.write(0x00);
        b.write(0x04);
        b.write(progName.length / 2);
        write(b, progName);
        b.write(16); // major
        b.write(0); // minor
        b.write(0); // build hi
        b.write(1); // build lo
    }

    private static void writeEnhancedRoutingEnvChange(ByteArrayOutputStream b, int port, String database) {
        byte[] server = LOOPBACK.getBytes(StandardCharsets.UTF_16LE);
        byte[] db = database.getBytes(StandardCharsets.UTF_16LE);
        int routingDataLength = 1 + 2 + 2 + server.length + 2 + db.length;
        int envValueLength = 1 + 2 + routingDataLength + 2;
        b.write(TDS.TDS_ENV_CHG);
        writeUShortLE(b, envValueLength);
        b.write(21); // ENVCHANGE enhanced routing
        writeUShortLE(b, routingDataLength);
        b.write(0); // protocol TCP
        writeUShortLE(b, port);
        writeUShortLE(b, LOOPBACK.length());
        write(b, server);
        writeUShortLE(b, database.length());
        write(b, db);
        writeUShortLE(b, 0); // old value
    }

    private static byte[] done() {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        b.write(TDS.TDS_DONE);
        writeUShortLE(b, 0); // status
        writeUShortLE(b, 0); // curcmd
        writeIntLE(b, 0); // row count (8 bytes)
        writeIntLE(b, 0);
        return b.toByteArray();
    }

    private static void writeUShortLE(ByteArrayOutputStream b, int v) {
        b.write(v & 0xFF);
        b.write((v >> 8) & 0xFF);
    }

    private static void writeIntLE(ByteArrayOutputStream b, int v) {
        writeUShortLE(b, v & 0xFFFF);
        writeUShortLE(b, (v >> 16) & 0xFFFF);
    }

    private static int readUShortLE(byte[] a, int offset) {
        return (a[offset] & 0xFF) | ((a[offset + 1] & 0xFF) << 8);
    }

    private static void write(ByteArrayOutputStream b, byte[] bytes) {
        b.write(bytes, 0, bytes.length);
    }
}
