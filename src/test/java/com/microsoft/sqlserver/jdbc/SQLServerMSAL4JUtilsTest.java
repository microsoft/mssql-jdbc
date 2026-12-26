/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import org.junit.jupiter.api.Test;

import com.microsoft.aad.msal4j.InteractiveRequestParameters;


/**
 * Unit tests for {@link SQLServerMSAL4JUtils} that do not require a SQL Server
 * connection or an interactive Azure AD sign-in.
 */
public class SQLServerMSAL4JUtilsTest {

    /**
     * Regression guard for the ActiveDirectoryInteractive hardening: the MSAL4J
     * interactive token request must include {@code response_mode=form_post}
     * so the AAD authorization response is delivered as an HTTP POST body to
     * the loopback redirect URI instead of in the URL. This prevents the auth
     * code / state from leaking via browser history, referrers, or
     * redirect-based phishing.
     */
    @Test
    public void testInteractiveRequestUsesFormPostResponseMode() throws Exception {
        String user = "user@contoso.com";
        String spn = "https://database.windows.net";

        InteractiveRequestParameters params = SQLServerMSAL4JUtils.buildInteractiveRequestParameters(
                new URI(SQLServerMSAL4JUtils.REDIRECTURI), user, spn);

        assertNotNull(params.extraQueryParameters(), "extraQueryParameters must not be null");
        assertEquals("form_post", params.extraQueryParameters().get("response_mode"),
                "response_mode must be form_post to avoid leaking the auth code via the redirect URL");
        assertEquals(user, params.loginHint(), "loginHint should be propagated from the connection user");
        assertTrue(params.scopes().contains(spn + SQLServerMSAL4JUtils.SLASH_DEFAULT),
                "scopes must contain the resource SPN with the /.default suffix");
    }

    /**
     * The user principal name is usually an email address, so the FedAuth trace must not carry it.
     */
    @Test
    public void testPasswordTokenTraceOmitsUser() throws Exception {
        String user = "trace-user@example.invalid";
        Logger logger = Logger.getLogger("com.microsoft.sqlserver.jdbc.SQLServerMSAL4JUtils");
        Level previousLevel = logger.getLevel();
        List<String> messages = new ArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                messages.add(record.getMessage());
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        handler.setLevel(Level.ALL);
        logger.setLevel(Level.ALL);
        logger.addHandler(handler);
        try (SQLServerConnection connection = new SQLServerConnection("SQLServerMSAL4JUtilsTest")) {
            SQLServerConnection.SqlFedAuthInfo fedAuthInfo = connection.new SqlFedAuthInfo();
            // An authority that is not a URL fails in the MSAL builder, before any request leaves the machine.
            fedAuthInfo.stsurl = "not a url";
            fedAuthInfo.spn = "https://database.example.invalid";

            // The first call caches an entry for the user; the second, once it has expired, replaces it.
            assertThrows(SQLServerException.class, () -> SQLServerMSAL4JUtils.getSqlFedAuthToken(fedAuthInfo, user,
                    "not-a-password", "ActiveDirectoryPassword", 2000));
            expireTokenCache();
            assertThrows(SQLServerException.class, () -> SQLServerMSAL4JUtils.getSqlFedAuthToken(fedAuthInfo, user,
                    "not-a-password", "ActiveDirectoryPassword", 2000));
        } finally {
            logger.removeHandler(handler);
            logger.setLevel(previousLevel);
        }

        assertTrue(messages.stream().anyMatch(m -> m.contains("entry expired")),
                "the expired cache entry should have been traced: " + messages);
        for (String message : messages) {
            assertFalse(message.contains(user), "trace line carries the user: " + message);
        }
    }

    private static void expireTokenCache() throws Exception {
        Field mapField = SQLServerMSAL4JUtils.class.getDeclaredField("TOKEN_CACHE_MAP");
        mapField.setAccessible(true);
        Object tokenCacheMap = mapField.get(null);
        Field entriesField = tokenCacheMap.getClass().getDeclaredField("tokenCacheMap");
        entriesField.setAccessible(true);
        for (Object entry : ((Map<?, ?>) entriesField.get(tokenCacheMap)).values()) {
            ((PersistentTokenCacheAccessAspect) entry).setExpiryTime(0);
        }
    }
}
