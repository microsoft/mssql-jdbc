/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.net.Socket;
import java.util.Arrays;
import java.util.Properties;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;


/**
 * Verifies that federated authentication is selected for Entra modes and that login packets do not contain SQL
 * credentials when the server does not require federated authentication.
 */
class FedAuthAuthenticationModeTest {
    /**
     * Covers the login packet sent after either a zero FEDAUTHREQUIRED response or no such option. Both responses leave
     * the driver's parsed flag false, but explicit Service Principal authentication must still use federated login.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("serverFedAuthResponses")
    void testServicePrincipalLoginDoesNotSendSqlCredentials(String serverResponse, boolean fedAuthOptionPresent)
            throws Exception {
        try (SQLServerConnection connection = new SQLServerConnection("FedAuthAuthenticationModeTest");
                Socket socket = new Socket();
                ByteArrayOutputStream loginRequest = new ByteArrayOutputStream()) {
            Properties properties = new Properties();
            properties.setProperty(SQLServerDriverStringProperty.USER.toString(), "service-principal-id");
            properties.setProperty(SQLServerDriverStringProperty.PASSWORD.toString(), "service-principal-secret");
            properties.setProperty(SQLServerDriverStringProperty.APPLICATION_NAME.toString(), "FedAuth test");
            properties.setProperty(SQLServerDriverStringProperty.SERVER_NAME.toString(), "localhost");
            properties.setProperty(SQLServerDriverStringProperty.DATABASE_NAME.toString(), "testdb");
            properties.setProperty(SQLServerDriverStringProperty.MAX_RESULT_BUFFER.toString(), "-1");
            connection.activeConnectionProperties = properties;
            connection.columnEncryptionSetting = ColumnEncryptionSetting.DISABLED.toString();
            connection.encryptOption = "false";
            setConnectionField(connection, "authenticationString",
                    SqlAuthentication.ACTIVE_DIRECTORY_SERVICE_PRINCIPAL.toString());
            if (fedAuthOptionPresent) {
                setConnectionField(connection, "fedAuthRequiredPreLoginResponse", false);
            }
            setConnectionField(connection, "serverMajorVersion", 16);
            setConnectionField(connection, "hostName", "FedAuthAuthenticationModeTest");
            setConnectionField(connection, "negotiatedEncryptionLevel", TDS.ENCRYPT_OFF);

            TDSChannel channel = new TDSChannel(connection);
            setChannelField(channel, "tcpSocket", socket);
            setChannelField(channel, "outputStream", loginRequest);
            setChannelField(channel, "inputStream", new ByteArrayInputStream(loginAckResponse()));
            setConnectionField(connection, "tdsChannel", channel);

            connection.executeCommand(newLogonCommand(connection));

            byte[] loginPayload = loginPayload(loginRequest.toByteArray());
            assertEquals(0, readUnsignedShortLE(loginPayload, 42),
                    serverResponse + ": LOGIN7 UserName must be empty");
            assertEquals(0, readUnsignedShortLE(loginPayload, 46),
                    serverResponse + ": LOGIN7 Password must be empty");
            assertFedAuthFeatureHasNoEcho(loginPayload, serverResponse);
        }
    }

    /**
     * The driver records both a zero value and an absent option as a false FedAuth-required flag.
     */
    private static Stream<Arguments> serverFedAuthResponses() {
        return Stream.of(Arguments.of("FEDAUTHREQUIRED=0", true), Arguments.of("FEDAUTHREQUIRED omitted", false));
    }

    /**
     * Supplies the minimal server response needed for the real logon command to finish without a SQL Server.
     */
    private static byte[] loginAckResponse() {
        byte[] loginAck = {(byte) TDS.TDS_LOGIN_ACK, 0, 10, 1, 0x74, 0, 0, 4, 0, 16, 0, 0, 1};
        byte[] response = new byte[TDS.PACKET_HEADER_SIZE + loginAck.length];
        response[0] = TDS.PKT_REPLY;
        response[1] = TDS.STATUS_BIT_EOM;
        response[2] = (byte) (response.length >> 8);
        response[3] = (byte) response.length;
        response[6] = 1;
        System.arraycopy(loginAck, 0, response, TDS.PACKET_HEADER_SIZE, loginAck.length);
        return response;
    }

    private static TDSCommand newLogonCommand(SQLServerConnection connection) throws Exception {
        Class<?> commandClass = Class.forName(SQLServerConnection.class.getName() + "$LogonCommand");
        Constructor<?> constructor = commandClass.getDeclaredConstructor(SQLServerConnection.class);
        constructor.setAccessible(true);
        return (TDSCommand) constructor.newInstance(connection);
    }

    private static byte[] loginPayload(byte[] packet) {
        assertEquals(TDS.PKT_LOGON70, packet[0], "Expected the captured TDS packet to be LOGIN7");
        int packetLength = (packet[2] & 0xFF) << 8 | packet[3] & 0xFF;
        assertEquals(packetLength, packet.length, "Expected the complete LOGIN7 packet");
        return Arrays.copyOfRange(packet, TDS.PACKET_HEADER_SIZE, packetLength);
    }

    /**
     * Reads LOGIN7 feature extensions and verifies the FedAuth request uses the expected Service Principal workflow.
     */
    private static void assertFedAuthFeatureHasNoEcho(byte[] loginPayload, String serverResponse) {
        int extensionOffsetField = readUnsignedShortLE(loginPayload, 56);
        int featureOffset = readIntLE(loginPayload, extensionOffsetField);
        boolean foundFedAuthFeature = false;

        while (featureOffset < loginPayload.length) {
            int featureId = loginPayload[featureOffset++] & 0xFF;
            if (featureId == TDS.FEATURE_EXT_TERMINATOR) {
                break;
            }

            int featureDataLength = readIntLE(loginPayload, featureOffset);
            featureOffset += 4;
            if (featureId == TDS.TDS_FEATURE_EXT_FEDAUTH) {
                assertEquals(2, featureDataLength, "Expected an ADAL FedAuth feature extension");
                assertEquals(0, loginPayload[featureOffset] & 0x01,
                        serverResponse + ": FedAuth echo bit must be clear");
                assertEquals(TDS.ADALWORKFLOW_ACTIVEDIRECTORYSERVICEPRINCIPAL, loginPayload[featureOffset + 1],
                        "Expected the Service Principal authentication workflow");
                foundFedAuthFeature = true;
                break;
            }
            featureOffset += featureDataLength;
        }

        assertTrue(foundFedAuthFeature, serverResponse + ": LOGIN7 must contain a FedAuth feature extension");
    }

    private static int readUnsignedShortLE(byte[] bytes, int offset) {
        return bytes[offset] & 0xFF | (bytes[offset + 1] & 0xFF) << 8;
    }

    private static int readIntLE(byte[] bytes, int offset) {
        return bytes[offset] & 0xFF | (bytes[offset + 1] & 0xFF) << 8 | (bytes[offset + 2] & 0xFF) << 16
                | bytes[offset + 3] << 24;
    }

    private static void setConnectionField(SQLServerConnection connection, String fieldName, Object value)
            throws Exception {
        Field field = SQLServerConnection.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(connection, value);
    }

    private static void setChannelField(TDSChannel channel, String fieldName, Object value) throws Exception {
        Field field = TDSChannel.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        if (value instanceof InputStream) {
            Constructor<?> constructor = field.getType().getDeclaredConstructor(TDSChannel.class, InputStream.class);
            constructor.setAccessible(true);
            value = constructor.newInstance(channel, value);
        }
        field.set(channel, value);
    }

    /**
     * Each explicitly selected Entra mode must request federated authentication even if the server response is false.
     */
    @Test
    void testExplicitEntraModesRequestFederatedAuthenticationWhenServerDoesNotRequireIt() {
        String[] authenticationModes = {SqlAuthentication.ACTIVE_DIRECTORY_PASSWORD.toString(),
                SqlAuthentication.ACTIVE_DIRECTORY_MANAGED_IDENTITY.toString(),
                SqlAuthentication.ACTIVE_DIRECTORY_DEFAULT.toString(),
                SqlAuthentication.ACTIVE_DIRECTORY_SERVICE_PRINCIPAL.toString(),
                SqlAuthentication.ACTIVE_DIRECTORY_SERVICE_PRINCIPAL_CERTIFICATE.toString(),
                SqlAuthentication.ACTIVE_DIRECTORY_INTERACTIVE.toString()};

        for (String authenticationMode : authenticationModes) {
            assertTrue(SQLServerConnection.shouldRequestFederatedAuthenticationInfo(authenticationMode, false),
                    authenticationMode);
        }
    }

    /**
     * Integrated authentication can use SSPI, so its FedAuth request still depends on the server response.
     */
    @Test
    void testIntegratedAuthenticationUsesServerFedAuthResponse() {
        String authenticationMode = SqlAuthentication.ACTIVE_DIRECTORY_INTEGRATED.toString();

        assertFalse(SQLServerConnection.shouldRequestFederatedAuthenticationInfo(authenticationMode, false));
        assertTrue(SQLServerConnection.shouldRequestFederatedAuthenticationInfo(authenticationMode, true));
    }

    /**
     * SQL authentication must not acquire a FedAuth feature extension.
     */
    @Test
    void testSqlAuthenticationDoesNotRequestFederatedAuthentication() {
        assertFalse(SQLServerConnection.shouldRequestFederatedAuthenticationInfo(
                SqlAuthentication.SQLPASSWORD.toString(), false));
    }
}
