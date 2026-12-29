/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Paths;

import org.junit.jupiter.api.Test;


class JaasConfigSourceTest {
    @Test
    void acceptsFileSources() {
        String fileUri = Paths.get("jaas.conf").toAbsolutePath().toUri().toString();
        assertDoesNotThrow(() -> KerbAuthentication.assertSafeJaasLoginConfigSources("${user.home}/jaas.conf", true,
                index -> index == 1 ? fileUri : null));
    }

    @Test
    void checksAdditionalSources() {
        String fileUri = Paths.get("jaas.conf").toAbsolutePath().toUri().toString();
        assertThrows(SQLServerException.class,
                () -> KerbAuthentication.assertSafeJaasLoginConfigSources("jaas.conf", true,
                        index -> index == 1 ? fileUri : index == 2 ? "another.conf" : null));
    }

    @Test
    void overrideAppliesOnlyWhenSystemSourceIsEnabled() {
        assertDoesNotThrow(() -> KerbAuthentication.assertSafeJaasLoginConfigSources("=jaas.conf", true,
                index -> "another.conf"));
        assertThrows(SQLServerException.class, () -> KerbAuthentication.assertSafeJaasLoginConfigSources("=jaas.conf",
                false, index -> "another.conf"));
    }
}
