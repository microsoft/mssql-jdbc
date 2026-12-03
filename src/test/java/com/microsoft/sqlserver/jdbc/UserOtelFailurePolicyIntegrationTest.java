/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.microsoft.sqlserver.testframework.AbstractTest;

/** Live SQL verification; uses the repository's configured test database, never an embedded connection string. */
@Tag("reqExternalSetup")
class UserOtelFailurePolicyIntegrationTest extends AbstractTest {
    @Test
    void invalidTelemetryDoesNotChangeQueryResultsOrSqlErrors() throws Exception {
        String url = TestUtils.addOrOverrideProperty(connectionString, "otelEndpoint", "ftp://localhost:4318");
        url = TestUtils.addOrOverrideProperty(url, "otelTelemetryFailOnError", "false");
        try (Connection connection = DriverManager.getConnection(url);
                Statement statement = connection.createStatement()) {
            try (ResultSet result = statement.executeQuery("SELECT 1")) {
                assertTrue(result.next());
                assertEquals(1, result.getInt(1));
            }
            SQLServerException failure = assertThrows(SQLServerException.class,
                    () -> statement.execute("SELECT FROM"));
            assertEquals(156, failure.getErrorCode());
            try (ResultSet result = statement.executeQuery("SELECT 2")) {
                assertTrue(result.next());
                assertEquals(2, result.getInt(1));
            }
        }
    }

    @Test
    void strictInvalidTelemetryPreventsSqlConnection() {
        String url = TestUtils.addOrOverrideProperty(connectionString, "otelEndpoint", "ftp://localhost:4318");
        String strictUrl = TestUtils.addOrOverrideProperty(url, "otelTelemetryFailOnError", "true");
        SQLServerException failure = assertThrows(SQLServerException.class,
                () -> DriverManager.getConnection(strictUrl));
        assertEquals("Invalid user telemetry configuration.", failure.getMessage());
        assertNull(failure.getCause());
    }
}