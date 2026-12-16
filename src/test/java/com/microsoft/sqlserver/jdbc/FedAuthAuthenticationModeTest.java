/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;


class FedAuthAuthenticationModeTest {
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

    @Test
    void testIntegratedAuthenticationUsesServerFedAuthResponse() {
        String authenticationMode = SqlAuthentication.ACTIVE_DIRECTORY_INTEGRATED.toString();

        assertFalse(SQLServerConnection.shouldRequestFederatedAuthenticationInfo(authenticationMode, false));
        assertTrue(SQLServerConnection.shouldRequestFederatedAuthenticationInfo(authenticationMode, true));
    }

    @Test
    void testSqlAuthenticationDoesNotRequestFederatedAuthentication() {
        assertFalse(SQLServerConnection.shouldRequestFederatedAuthenticationInfo(
                SqlAuthentication.SQLPASSWORD.toString(), false));
    }
}
