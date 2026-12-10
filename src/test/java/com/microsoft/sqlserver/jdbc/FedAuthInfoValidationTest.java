/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Properties;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;


/**
 * Exercises FedAuth metadata policy and the login dispatch boundary without a database or identity endpoint.
 */
class FedAuthInfoValidationTest {
    private static final String AUTHORITY = "https://login.microsoftonline.com/11111111-2222-3333-4444-555555555555";
    private static final String AUDIENCE = "https://database.windows.net/";
    private static final String TOKEN = "offline-fedauth-token";

    /**
     * Validation must not rewrite accepted authorities, including legacy aliases and sovereign-cloud endpoints.
     */
    @ParameterizedTest
    @ValueSource(strings = {AUTHORITY, AUTHORITY + "/", "https://login.windows.net/tenant",
            "https://sts.windows.net/11111111-2222-3333-4444-555555555555/", "https://login.microsoftonline.us/tenant",
            "https://login.usgovcloudapi.net/tenant", "https://login.chinacloudapi.cn/tenant",
            "https://login.partner.microsoftonline.cn/tenant", "https://login.microsoftonline.de/tenant",
            "https://login.microsoftonline.com/contoso.onmicrosoft.com", "https://login.microsoftonline.com/common",
            "HTTPS://LOGIN.MICROSOFTONLINE.COM:443/tenant"})
    void testSupportedAuthoritiesPreserveCallbackArguments(String authority) throws Exception {
        assertAccepted(authority, AUDIENCE, false);
    }

    /**
     * Both existing trailing-slash forms must reach the callback unchanged; scope construction remains downstream.
     */
    @ParameterizedTest
    @ValueSource(strings = {"https://database.windows.net", AUDIENCE, "https://database.usgovcloudapi.net",
            "https://database.usgovcloudapi.net/", "https://database.chinacloudapi.cn",
            "https://database.chinacloudapi.cn/", "https://database.cloudapi.de", "https://database.cloudapi.de/"})
    void testSupportedSqlAudiencesPreserveCallbackArguments(String audience) throws Exception {
        assertAccepted(AUTHORITY, audience, false);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"https://localhost/adfs", "https://example.test/tenant",
            "https://login.microsoftonline.com.example.test/tenant",
            "https://example.test/login.microsoftonline.com/tenant",
            "https://login.microsoftonline.com@localhost/tenant", "https://unused@login.microsoftonline.com/tenant",
            "http://login.microsoftonline.com/tenant", "//login.microsoftonline.com/tenant",
            "https://login.microsoftonline.com:8443/tenant", "https://login.microsoftonline.com:invalid/tenant",
            "https://login.microsoftonline.com./tenant", "https://login.microsoftonline.com",
            "https://login.microsoftonline.com/", "https://login.microsoftonline.com/adfs",
            "https://login.microsoftonline.com/ADFS/", "https://login.microsoftonline.com/%61dfs",
            "https://login.microsoftonline.com/tenant/adfs", "https://login.microsoftonline.com/tfp/tenant/policy",
            "https://login.microsoftonline.com/tfp", "https://login.microsoftonline.com/../tenant",
            "https://login.microsoftonline.com/tenant/..", "https://login.microsoftonline.com/tenant%2fadfs",
            "https://login.microsoftonline.com/tenant%5cadfs", "https://login.microsoftonline.com/tenant?unused=value",
            "https://login.microsoftonline.com/tenant?", "https://login.microsoftonline.com/tenant#unused",
            "https://login.microsoftonline.com/tenant#", " https://login.microsoftonline.com/tenant",
            "https://login.microsoftonline.com/tenant ", "https:\\\\login.microsoftonline.com\\tenant"})
    void testUnsupportedAuthoritiesRejectedBeforeCallback(String authority) throws Exception {
        assertRejected(authority, AUDIENCE, "R_FedAuthInfoInvalidStsurl", false);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"https://management.azure.com/", "https://vault.azure.net/", "https://graph.microsoft.com/",
            "https://ossrdbms-aad.database.windows.net/", "https://server.database.windows.net/",
            "https://database.windows.net.example.test/", "https://example.test/database.windows.net/",
            "https://database.windows.net@localhost/", "https://unused@database.windows.net/",
            "http://database.windows.net/", "//database.windows.net/", "https://database.windows.net:443/",
            "https://database.windows.net:/", "https://database.windows.net:8443/", "https://database.windows.net./",
            "https://database.windows.net//", "https://database.windows.net/.default",
            "https://database.windows.net/unused", "https://database.windows.net/%2f",
            "https://database.windows.net/?unused=value", "https://database.windows.net/?",
            "https://database.windows.net/#unused", "https://database.windows.net/#",
            "https://database.windows.net/ https://management.azure.com/", " https://database.windows.net/",
            "https://database.windows.net/ "})
    void testUnsupportedAudiencesRejectedBeforeCallback(String audience) throws Exception {
        assertRejected(AUTHORITY, audience, "R_FedAuthInfoInvalidSpn", false);
    }

    /**
     * Class-based callbacks must not even be constructed for metadata outside the supported policy.
     */
    @ParameterizedTest
    @MethodSource("unsupportedMetadata")
    void testRejectedBeforeCallbackClassConstruction(String authority, String audience,
            String errorKey) throws Exception {
        assertRejected(authority, audience, errorKey, true);
    }

    /**
     * Every built-in authentication mode shares the same gate, including both Java and native integrated paths.
     */
    @ParameterizedTest
    @MethodSource("authenticationModes")
    void testRejectedBeforeBuiltInTokenAcquisition(SqlAuthentication authentication, String authority, String audience,
            String errorKey) throws Exception {
        try (SQLServerConnection connection = connection(authentication);
                MockedStatic<SQLServerMSAL4JUtils> msal = mockStatic(SQLServerMSAL4JUtils.class);
                MockedStatic<SQLServerSecurityUtility> azureIdentity = mockStatic(SQLServerSecurityUtility.class);
                MockedStatic<AuthenticationJNI> nativeIdentity = mockStatic(AuthenticationJNI.class)) {
            SQLServerException error = assertThrows(SQLServerException.class,
                    () -> connection.onFedAuthInfo(info(connection, authority, audience), null));

            assertEquals(SQLServerException.getErrString(errorKey), error.getMessage());
            msal.verifyNoInteractions();
            azureIdentity.verifyNoInteractions();
            nativeIdentity.verifyNoInteractions();
        }
    }

    /**
     * Integrates UTF-16 metadata decoding, option offsets, packet boundaries, and authentication dispatch.
     */
    @ParameterizedTest
    @MethodSource("wireMetadata")
    void testWireMetadataValidatedBeforeAuthentication(String authority, String audience,
            String errorKey) throws Exception {
        if (null == errorKey) {
            assertAccepted(authority, audience, true);
        } else {
            try (SQLServerConnection connection = connection(SqlAuthentication.NOT_SPECIFIED)) {
                SQLServerAccessTokenCallback callback = mock(SQLServerAccessTokenCallback.class);
                setField(connection, "accessTokenCallback", callback);
                TDSReader reader = reader(connection, authority, audience);

                SQLServerException error = assertThrows(SQLServerException.class,
                        () -> connection.processFedAuthInfo(reader, null));

                assertEquals(SQLServerException.getErrString(errorKey), error.getMessage());
                verifyNoInteractions(callback);
            }
        }
    }

    /**
     * Completes the metadata-to-token path with an offline callback and checks the existing token message bytes.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSupportedMetadataStillSendsCallbackToken(boolean callbackClass) throws Exception {
        try (SQLServerConnection connection = connection(SqlAuthentication.NOT_SPECIFIED)) {
            SQLServerAccessTokenCallback callback = mock(SQLServerAccessTokenCallback.class);
            if (callbackClass) {
                setField(connection, "accessTokenCallbackClass", OfflineCallback.class.getName());
            } else {
                when(callback.getAccessToken(AUDIENCE, AUTHORITY))
                        .thenReturn(new SqlAuthenticationToken(TOKEN, Long.MAX_VALUE));
                setField(connection, "accessTokenCallback", callback);
            }
            TDSChannel channel = mock(TDSChannel.class);
            TDSWriter writer = mock(TDSWriter.class);
            TDSReader response = mock(TDSReader.class);
            setField(connection, "tdsChannel", channel);
            when(channel.getWriter()).thenReturn(writer);
            when(channel.getReader(any(TDSCommand.class))).thenAnswer(invocation -> {
                when(response.getCommand()).thenReturn(invocation.getArgument(0));
                return response;
            });
            when(response.peekTokenType()).thenReturn(-1);

            connection.processFedAuthInfo(reader(connection, AUTHORITY, AUDIENCE),
                    new TDSTokenHandler("FedAuthInfoValidationTest"));

            byte[] tokenBytes = TOKEN.getBytes(StandardCharsets.UTF_16LE);
            verify(writer).startMessage(any(TDSCommand.class), eq(TDS.PKT_FEDAUTH_TOKEN_MESSAGE));
            verify(writer).writeInt(tokenBytes.length + 4);
            verify(writer).writeInt(tokenBytes.length);
            verify(writer).writeBytes(tokenBytes, 0, tokenBytes.length);
            verify(writer).endMessage();
            if (callbackClass) {
                verifyNoInteractions(callback);
            } else {
                verify(callback).getAccessToken(AUDIENCE, AUTHORITY);
            }
        }
    }

    private static Stream<Arguments> unsupportedMetadata() {
        return Stream.of(Arguments.of("https://localhost/adfs", AUDIENCE, "R_FedAuthInfoInvalidStsurl"),
                Arguments.of(AUTHORITY, "https://management.azure.com/", "R_FedAuthInfoInvalidSpn"));
    }

    private static Stream<Arguments> authenticationModes() {
        return Stream
                .of(SqlAuthentication.ACTIVE_DIRECTORY_PASSWORD, SqlAuthentication.ACTIVE_DIRECTORY_SERVICE_PRINCIPAL,
                        SqlAuthentication.ACTIVE_DIRECTORY_SERVICE_PRINCIPAL_CERTIFICATE,
                        SqlAuthentication.ACTIVE_DIRECTORY_MANAGED_IDENTITY, SqlAuthentication.ACTIVE_DIRECTORY_DEFAULT,
                        SqlAuthentication.ACTIVE_DIRECTORY_INTEGRATED, SqlAuthentication.ACTIVE_DIRECTORY_INTERACTIVE)
                .flatMap(mode -> unsupportedMetadata().map(values -> {
                    Object[] metadata = values.get();
                    return Arguments.of(mode, metadata[0], metadata[1], metadata[2]);
                }));
    }

    private static Stream<Arguments> wireMetadata() {
        return Stream.concat(Stream.of(Arguments.of(AUTHORITY, AUDIENCE, null)), unsupportedMetadata());
    }

    private static void assertAccepted(String authority, String audience, boolean fromWire) throws Exception {
        try (SQLServerConnection connection = connection(SqlAuthentication.NOT_SPECIFIED)) {
            SQLServerAccessTokenCallback callback = mock(SQLServerAccessTokenCallback.class);
            RuntimeException reachedCallback = new IllegalStateException("Reached the offline callback");
            when(callback.getAccessToken(anyString(), anyString())).thenThrow(reachedCallback);
            setField(connection, "accessTokenCallback", callback);

            // Stop at the callback so accepted scenarios cannot contact an identity endpoint or send a token.
            RuntimeException actual = assertThrows(RuntimeException.class, () -> {
                if (fromWire) {
                    connection.processFedAuthInfo(reader(connection, authority, audience), null);
                } else {
                    connection.onFedAuthInfo(info(connection, authority, audience), null);
                }
            });
            assertSame(reachedCallback, actual);
            verify(callback).getAccessToken(audience, authority);
        }
    }

    private static void assertRejected(String authority, String audience, String errorKey,
            boolean callbackClass) throws Exception {
        try (SQLServerConnection connection = connection(SqlAuthentication.NOT_SPECIFIED)) {
            SQLServerAccessTokenCallback callback = mock(SQLServerAccessTokenCallback.class);
            setField(connection, "accessTokenCallback", callback);
            if (callbackClass) {
                setField(connection, "accessTokenCallbackClass", UnexpectedCallback.class.getName());
            }
            SQLServerException error = assertThrows(SQLServerException.class,
                    () -> connection.onFedAuthInfo(info(connection, authority, audience), null));

            assertEquals(SQLServerException.getErrString(errorKey), error.getMessage());
            verifyNoInteractions(callback);
        }
    }

    private static SQLServerConnection connection(SqlAuthentication authentication) throws Exception {
        SQLServerConnection connection = new SQLServerConnection("FedAuthInfoValidationTest");
        connection.columnEncryptionSetting = ColumnEncryptionSetting.DISABLED.toString();
        connection.activeConnectionProperties = new Properties();
        connection.activeConnectionProperties.setProperty("user", "unused");
        connection.activeConnectionProperties.setProperty("password", "unused");
        setField(connection, "authenticationString", authentication.toString());
        return connection;
    }

    private static SQLServerConnection.SqlFedAuthInfo info(SQLServerConnection connection, String authority,
            String audience) {
        SQLServerConnection.SqlFedAuthInfo info = connection.new SqlFedAuthInfo();
        info.stsurl = authority;
        info.spn = audience;
        return info;
    }

    /**
     * Produces a complete FEDAUTHINFO token and splits it across small in-memory TDS packets.
     */
    private static TDSReader reader(SQLServerConnection connection, String authority, String audience) {
        byte[] stsurl = authority.getBytes(StandardCharsets.UTF_16LE);
        byte[] spn = audience.getBytes(StandardCharsets.UTF_16LE);
        int dataOffset = 4 + 2 * 9;
        int tokenLength = dataOffset + stsurl.length + spn.length;
        byte[] wire = ByteBuffer.allocate(5 + tokenLength).order(ByteOrder.LITTLE_ENDIAN)
                .put((byte) TDS.TDS_FEDAUTHINFO).putInt(tokenLength).putInt(2).put(TDS.FEDAUTH_INFO_ID_STSURL)
                .putInt(stsurl.length).putInt(dataOffset).put(TDS.FEDAUTH_INFO_ID_SPN).putInt(spn.length)
                .putInt(dataOffset + stsurl.length).put(stsurl).put(spn).array();
        TDSReader reader = new TDSReader(null, connection, mock(TDSCommand.class));
        TDSPacket previous = reader.mark().packet;
        for (int offset = 0; offset < wire.length; offset += 31) {
            byte[] payload = Arrays.copyOfRange(wire, offset, Math.min(wire.length, offset + 31));
            TDSPacket packet = new TDSPacket(payload.length);
            System.arraycopy(payload, 0, packet.payload, 0, payload.length);
            packet.payloadLength = payload.length;
            previous.next = packet;
            previous = packet;
        }
        return reader;
    }

    private static void setField(SQLServerConnection connection, String name, Object value) throws Exception {
        Field field = SQLServerConnection.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(connection, value);
    }

    public static final class UnexpectedCallback implements SQLServerAccessTokenCallback {
        public UnexpectedCallback() {
            throw new AssertionError("Rejected metadata must not construct a callback");
        }

        @Override
        public SqlAuthenticationToken getAccessToken(String spn, String stsurl) {
            throw new AssertionError("Rejected metadata must not invoke a callback");
        }
    }

    public static final class OfflineCallback implements SQLServerAccessTokenCallback {
        @Override
        public SqlAuthenticationToken getAccessToken(String spn, String stsurl) {
            assertEquals(AUDIENCE, spn);
            assertEquals(AUTHORITY, stsurl);
            return new SqlAuthenticationToken(TOKEN, Long.MAX_VALUE);
        }
    }
}
