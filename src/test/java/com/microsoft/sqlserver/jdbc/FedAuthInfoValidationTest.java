/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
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
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.stubbing.Answer;


/**
 * Exercises built-in authority validation and unchanged authentication dispatch without real identity requests.
 */
class FedAuthInfoValidationTest {
    private static final String AUTHORITY = "https://login.microsoftonline.com/11111111-2222-3333-4444-555555555555";
    private static final String AUDIENCE = "https://database.windows.net/";
    private static final String CUSTOM_AUTHORITY = "https://identity.example.test/custom/authority";
    private static final String CUSTOM_AUDIENCE = "https://cluster.kusto.windows.net";
    private static final String TOKEN = "offline-fedauth-token";

    /**
     * Built-in authentication supports public, sovereign and test-cloud authority aliases.
     */
    @ParameterizedTest
    @ValueSource(strings = {AUTHORITY, AUTHORITY + "/", "https://login.windows.net/tenant",
            "https://sts.windows.net/11111111-2222-3333-4444-555555555555/", "https://login.microsoftonline.us/tenant",
            "https://login.usgovcloudapi.net/tenant", "https://login.chinacloudapi.cn/tenant",
            "https://login.partner.microsoftonline.cn/tenant", "https://login.microsoftonline.de/tenant",
            "https://login.microsoft.com/tenant", "https://login-us.microsoftonline.com/tenant",
            "https://login.windows-ppe.net/tenant", "https://sts.windows-ppe.net/tenant",
            "https://login.microsoft-ppe.com/tenant", "https://login.sovcloud-identity.fr/tenant",
            "https://login.sovcloud-identity.de/tenant", "https://login.sovcloud-identity.sg/tenant",
            "https://login.microsoftonline.com/contoso.onmicrosoft.com", "https://login.microsoftonline.com/common",
            "https://login.microsoftonline.com/tenant_name"})
    void testSupportedBuiltInAuthorities(String authority) throws Exception {
        assertBuiltInAccepted(SqlAuthentication.ACTIVE_DIRECTORY_PASSWORD, authority, AUDIENCE,
                authority.endsWith("/") ? authority.substring(0, authority.length() - 1) : authority);
    }

    /**
     * Rebuild the authority from checked parts so provider-specific URL parsing cannot reinterpret it.
     */
    @ParameterizedTest
    @ValueSource(strings = {"HTTPS://LOGIN.MICROSOFTONLINE.COM:443/tenant", "https://login.microsoftonline.com./tenant",
            "https://login.microsoftonline.com/tenant/", "https://login.microsoftonline.com/tenant/oauth2/authorize",
            "https://login.microsoftonline.com/tenant/oauth2/v2.0/authorize"})
    void testBuiltInAuthoritiesUseCanonicalHostAndTenant(String authority) throws Exception {
        assertBuiltInAccepted(SqlAuthentication.ACTIVE_DIRECTORY_PASSWORD, authority, AUDIENCE,
                "https://login.microsoftonline.com/tenant");
    }

    @ParameterizedTest
    @ValueSource(strings = {"ActiveDirectoryPassword", "ActiveDirectoryServicePrincipal",
            "ActiveDirectoryServicePrincipalCertificate", "ActiveDirectoryIntegrated", "ActiveDirectoryInteractive"})
    void testBuiltInProvidersReceiveCanonicalAuthority(String authentication) throws Exception {
        assertBuiltInAccepted(SqlAuthentication.valueOfString(authentication),
                "HTTPS://LOGIN.MICROSOFTONLINE.COM:443/tenant/oauth2/authorize", CUSTOM_AUDIENCE,
                "https://login.microsoftonline.com/tenant");
    }

    @Test
    @EnabledOnOs(OS.WINDOWS)
    void testNativeIntegratedReceivesCanonicalAuthority() throws Exception {
        try (SQLServerConnection connection = connection(SqlAuthentication.ACTIVE_DIRECTORY_INTEGRATED);
                MockedStatic<SQLServerMSAL4JUtils> msal = mockStatic(SQLServerMSAL4JUtils.class);
                MockedStatic<AuthenticationJNI> nativeIdentity = mockStatic(AuthenticationJNI.class)) {
            IllegalStateException reachedNative = new IllegalStateException("Reached the offline native provider");
            nativeIdentity.when(AuthenticationJNI::isDllLoaded).thenReturn(true);
            nativeIdentity.when(() -> AuthenticationJNI.getAccessTokenForWindowsIntegrated(
                    eq("https://login.microsoftonline.com/tenant"), eq(CUSTOM_AUDIENCE), anyString(), anyString(),
                    anyLong())).thenThrow(reachedNative);

            assertSame(reachedNative,
                    assertThrows(IllegalStateException.class,
                            () -> connection.onFedAuthInfo(info(connection,
                                    "HTTPS://LOGIN.MICROSOFTONLINE.COM:443/tenant/oauth2/authorize", CUSTOM_AUDIENCE),
                                    null)));
            msal.verifyNoInteractions();
        }
    }

    /**
     * Resource selection remains unchanged, including SQL-compatible services and existing scope forms.
     */
    @ParameterizedTest
    @ValueSource(strings = {"https://database.windows.net", AUDIENCE, "https://database.usgovcloudapi.net",
            "https://database.usgovcloudapi.net/", "https://database.chinacloudapi.cn",
            "https://database.chinacloudapi.cn/", "https://database.cloudapi.de", "https://database.cloudapi.de/",
            "https://cluster.kusto.windows.net", "https://database.windows.net/.default",
            "https://management.azure.com/", "api://customer-configured-resource"})
    void testBuiltInAuthenticationPreservesAudience(String audience) throws Exception {
        assertBuiltInAccepted(SqlAuthentication.ACTIVE_DIRECTORY_SERVICE_PRINCIPAL, AUTHORITY, audience, AUTHORITY);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"https://localhost/adfs", "https://example.test/tenant",
            "https://login.microsoftonline.com.example.test/tenant",
            "https://example.test/login.microsoftonline.com/tenant",
            "https://login.microsoftonline.com@localhost/tenant", "https://unused@login.microsoftonline.com/tenant",
            "http://login.microsoftonline.com/tenant", "//login.microsoftonline.com/tenant",
            "https://login.microsoftonline.com:8443/tenant", "https://login.microsoftonline.com:invalid/tenant",
            "https://login.microsoftonline.com:/tenant", "https://login.microsoftonline.com",
            "https://login.microsoftonline.com/", "https://login.microsoftonline.com/adfs",
            "https://login.microsoftonline.com/ADFS/", "https://login.microsoftonline.com/%61dfs",
            "https://login.microsoftonline.com/tfp/tenant/policy", "https://login.microsoftonline.com/tfp",
            "https://login.microsoftonline.com/../tenant", "https://login.microsoftonline.com/./tenant",
            "https://login.microsoftonline.com/tenant%2fadfs", "https://login.microsoftonline.com/tenant%5cadfs",
            "https://login.microsoftonline.com/tenant?unused=value", "https://login.microsoftonline.com/tenant?",
            "https://login.microsoftonline.com/tenant#unused", "https://login.microsoftonline.com/tenant#",
            " https://login.microsoftonline.com/tenant", "https://login.microsoftonline.com/tenant ",
            "https:\\\\login.microsoftonline.com\\tenant", "https://127.0.0.1/tenant", "https://[::1]/tenant",
            "https://login.microsoftonline.com/tenant/path%2fother", "https://login.microsoftonline.com/ten\u00E1nt"})
    void testUnsupportedAuthoritiesRejectedBeforeBuiltInAuthentication(String authority) throws Exception {
        assertRejected(SqlAuthentication.ACTIVE_DIRECTORY_PASSWORD, authority, false);
    }

    /**
     * Application callbacks retain their original contract; their implementation controls authority trust.
     */
    @ParameterizedTest
    @ValueSource(strings = {AUTHORITY, "https://identity.example.test/custom/authority",
            "https://login.microsoftonline.com/tenant/oauth2/authorize"})
    void testCallbacksPreserveOriginalMetadata(String authority) throws Exception {
        assertAccepted(authority, "https://cluster.kusto.windows.net", false);
    }

    /**
     * Managed identity and DefaultAzureCredential select their own authorities, not the server's STSURL.
     */
    @ParameterizedTest
    @ValueSource(strings = {"ActiveDirectoryManagedIdentity", "ActiveDirectoryDefault"})
    void testAzureIdentityDoesNotValidateUnusedAuthority(String authentication) throws Exception {
        assertBuiltInAccepted(SqlAuthentication.valueOfString(authentication), "unused-server-sts",
                "https://cluster.kusto.windows.net", "unused-server-sts");
    }

    /**
     * Every built-in flow consuming STSURL is checked before invoking Java or native token providers.
     */
    @ParameterizedTest
    @MethodSource("authenticationModes")
    void testRejectedBeforeBuiltInTokenAcquisition(SqlAuthentication authentication, String authority,
            boolean fromWire) throws Exception {
        assertRejected(authentication, authority, fromWire);
    }

    /**
     * Integrates UTF-16 metadata decoding, option offsets, packet boundaries, and authentication dispatch.
     */
    @ParameterizedTest
    @ValueSource(strings = {AUTHORITY, "https://identity.example.test/custom/authority"})
    void testWireMetadataPreservesCallbackArguments(String authority) throws Exception {
        assertAccepted(authority, AUDIENCE, true);
    }

    /**
     * Completes the metadata-to-token path with an offline callback and checks the existing token message bytes.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCustomMetadataStillSendsCallbackToken(boolean callbackClass) throws Exception {
        try (SQLServerConnection connection = connection(SqlAuthentication.NOT_SPECIFIED)) {
            SQLServerAccessTokenCallback callback = mock(SQLServerAccessTokenCallback.class);
            if (callbackClass) {
                setField(connection, "accessTokenCallbackClass", OfflineCallback.class.getName());
            } else {
                when(callback.getAccessToken(CUSTOM_AUDIENCE, CUSTOM_AUTHORITY))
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

            connection.processFedAuthInfo(reader(connection, CUSTOM_AUTHORITY, CUSTOM_AUDIENCE),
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
                verify(callback).getAccessToken(CUSTOM_AUDIENCE, CUSTOM_AUTHORITY);
            }
        }
    }

    private static Stream<Arguments> authenticationModes() {
        return Stream
                .of(SqlAuthentication.ACTIVE_DIRECTORY_PASSWORD, SqlAuthentication.ACTIVE_DIRECTORY_SERVICE_PRINCIPAL,
                        SqlAuthentication.ACTIVE_DIRECTORY_SERVICE_PRINCIPAL_CERTIFICATE,
                        SqlAuthentication.ACTIVE_DIRECTORY_INTEGRATED, SqlAuthentication.ACTIVE_DIRECTORY_INTERACTIVE)
                .flatMap(mode -> Stream.of(Arguments.of(mode, "https://localhost/adfs", false),
                        Arguments.of(mode, "https://login.microsoftonline.com/adfs", false),
                        Arguments.of(mode, "https://localhost/adfs", true)));
    }

    private static void assertBuiltInAccepted(SqlAuthentication authentication, String authority, String audience,
            String expectedAuthority) throws Exception {
        try (SQLServerConnection connection = connection(authentication)) {
            SQLServerException reachedProvider = new SQLServerException("Reached the offline provider", null);
            Answer<Object> provider = invocation -> {
                if (invocation.getMethod().getName().startsWith("getSqlFedAuthToken")) {
                    SQLServerConnection.SqlFedAuthInfo metadata = invocation.getArgument(0);
                    assertEquals(expectedAuthority, metadata.stsurl);
                    assertEquals(audience, metadata.spn);
                } else {
                    assertEquals(audience, invocation.getArgument(0));
                }
                throw reachedProvider;
            };
            try (MockedStatic<SQLServerMSAL4JUtils> msal = mockStatic(SQLServerMSAL4JUtils.class, provider);
                    MockedStatic<SQLServerSecurityUtility> azureIdentity = mockStatic(SQLServerSecurityUtility.class,
                            provider);
                    MockedStatic<AuthenticationJNI> nativeIdentity = mockStatic(AuthenticationJNI.class)) {
                assertSame(reachedProvider, assertThrows(SQLServerException.class,
                        () -> connection.onFedAuthInfo(info(connection, authority, audience), null)));
                if (SqlAuthentication.ACTIVE_DIRECTORY_MANAGED_IDENTITY == authentication) {
                    azureIdentity.verify(() -> SQLServerSecurityUtility.getManagedIdentityCredAuthToken(eq(audience),
                            eq("unused"), anyLong()));
                } else if (SqlAuthentication.ACTIVE_DIRECTORY_DEFAULT == authentication) {
                    azureIdentity.verify(() -> SQLServerSecurityUtility.getDefaultAzureCredAuthToken(eq(audience),
                            eq("unused"), anyInt()));
                }
            }
        }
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

    private static void assertRejected(SqlAuthentication authentication, String authority,
            boolean fromWire) throws Exception {
        try (SQLServerConnection connection = connection(authentication);
                MockedStatic<SQLServerMSAL4JUtils> msal = mockStatic(SQLServerMSAL4JUtils.class);
                MockedStatic<SQLServerSecurityUtility> azureIdentity = mockStatic(SQLServerSecurityUtility.class);
                MockedStatic<AuthenticationJNI> nativeIdentity = mockStatic(AuthenticationJNI.class)) {
            SQLServerException error = assertThrows(SQLServerException.class, () -> {
                if (fromWire) {
                    connection.processFedAuthInfo(reader(connection, authority, AUDIENCE), null);
                } else {
                    connection.onFedAuthInfo(info(connection, authority, AUDIENCE), null);
                }
            });

            assertEquals(SQLServerException.getErrString("R_FedAuthInfoInvalidStsurl"), error.getMessage());
            msal.verifyNoInteractions();
            azureIdentity.verifyNoInteractions();
            nativeIdentity.verifyNoInteractions();
        }
    }

    private static SQLServerConnection connection(SqlAuthentication authentication) throws Exception {
        SQLServerConnection connection = new SQLServerConnection("FedAuthInfoValidationTest");
        connection.columnEncryptionSetting = ColumnEncryptionSetting.DISABLED.toString();
        connection.activeConnectionProperties = new Properties();
        connection.activeConnectionProperties.setProperty("user", "unused");
        connection.activeConnectionProperties.setProperty("password", "unused");
        setField(connection, "authenticationString", authentication.toString());
        setField(connection, "clientConnectionId", UUID.randomUUID());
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

    public static final class OfflineCallback implements SQLServerAccessTokenCallback {
        @Override
        public SqlAuthenticationToken getAccessToken(String spn, String stsurl) {
            assertEquals(CUSTOM_AUDIENCE, spn);
            assertEquals(CUSTOM_AUTHORITY, stsurl);
            return new SqlAuthenticationToken(TOKEN, Long.MAX_VALUE);
        }
    }
}
