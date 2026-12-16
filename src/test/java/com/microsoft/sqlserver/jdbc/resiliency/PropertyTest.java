/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc.resiliency;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import javax.sql.PooledConnection;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.microsoft.sqlserver.jdbc.ISQLServerConnection;
import com.microsoft.sqlserver.jdbc.SQLServerConnectionPoolDataSource;
import com.microsoft.sqlserver.jdbc.TestResource;
import com.microsoft.sqlserver.jdbc.TestUtils;
import com.microsoft.sqlserver.testframework.AbstractTest;
import com.microsoft.sqlserver.testframework.Constants;


@Tag(Constants.xSQLv11)
@Tag(Constants.xAzureSQLDW)
public class PropertyTest extends AbstractTest {

    @BeforeAll
    public static void setupTests() throws Exception {
        setConnection();
    }

    @ParameterizedTest
    @CsvSource({"0,false", "0,true", "1,false", "1,true"})
    public void testPooledIsolationResetWithoutConfiguredDefault(int retryCount, boolean useSql) throws SQLException {
        SQLServerConnectionPoolDataSource dataSource = new SQLServerConnectionPoolDataSource();
        String url = TestUtils.removeProperty(connectionString, "defaultTransactionIsolation");
        url = TestUtils.addOrOverrideProperty(url, "connectRetryCount", Integer.toString(retryCount));
        dataSource.setURL(TestUtils.addOrOverrideProperty(url, "connectRetryInterval", "1"));
        PooledConnection pooled = dataSource.getPooledConnection();
        try {
            for (int borrower = 0; borrower < 3; borrower++) {
                try (Connection connection = pooled.getConnection()) {
                    assertEquals(Connection.TRANSACTION_READ_COMMITTED, connection.getTransactionIsolation());
                    assertEquals("read committed", ResiliencyUtils.getUserOptions(connection).get("isolation level"),
                            "A new borrower must not inherit the previous borrower's isolation");
                    if (useSql) {
                        try (Statement statement = connection.createStatement()) {
                            statement.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE");
                        }
                    } else {
                        connection.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
                    }
                    assertEquals("serializable", ResiliencyUtils.getUserOptions(connection).get("isolation level"));
                    if (retryCount > 0 && borrower > 0) {
                        for (int attempt = 0; attempt < 2; attempt++) {
                            UUID connectionId = ((ISQLServerConnection) connection).getClientConnectionId();
                            ResiliencyUtils.minimizeIdleNetworkTracker(connection);
                            ResiliencyUtils.killConnection(connection, connectionString, 0);
                            assertEquals("serializable",
                                    ResiliencyUtils.getUserOptions(connection).get("isolation level"));
                            assertNotEquals(connectionId, ((ISQLServerConnection) connection).getClientConnectionId());
                            if (!useSql) {
                                assertEquals(Connection.TRANSACTION_SERIALIZABLE, connection.getTransactionIsolation());
                            }
                        }
                    }
                }
            }
        } finally {
            pooled.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testIsolationPreservedDuringRecovery(boolean useSql) throws SQLException {
        try (Connection connection = ResiliencyUtils.getConnection(isolationRecoveryUrl())) {
            assertIsolationPreservedDuringRecovery(connection, useSql);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPooledIsolationPreservedDuringRecovery(boolean useSql) throws SQLException {
        SQLServerConnectionPoolDataSource dataSource = new SQLServerConnectionPoolDataSource();
        dataSource.setURL(isolationRecoveryUrl());
        PooledConnection pooled = dataSource.getPooledConnection();
        try {
            try (Connection connection = pooled.getConnection()) {
                assertIsolationPreservedDuringRecovery(connection, useSql);
            }
            try (Connection nextBorrower = pooled.getConnection()) {
                assertEquals(Connection.TRANSACTION_SERIALIZABLE, nextBorrower.getTransactionIsolation());
                assertEquals("serializable", ResiliencyUtils.getUserOptions(nextBorrower).get("isolation level"));
            }
        } finally {
            pooled.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testUnchangedPooledIsolationPreservedDuringRecovery(boolean changeIsolation) throws SQLException {
        SQLServerConnectionPoolDataSource dataSource = new SQLServerConnectionPoolDataSource();
        dataSource.setURL(isolationRecoveryUrl());
        PooledConnection pooled = dataSource.getPooledConnection();
        try {
            try (Connection firstBorrower = pooled.getConnection();
                    Statement statement = firstBorrower.createStatement()) {
                assertEquals("serializable", ResiliencyUtils.getUserOptions(firstBorrower).get("isolation level"));
                statement.execute("SET LOCK_TIMEOUT 1234");
            }
            try (Connection nextBorrower = pooled.getConnection()) {
                assertEquals(Connection.TRANSACTION_SERIALIZABLE, nextBorrower.getTransactionIsolation());
                assertEquals("serializable", ResiliencyUtils.getUserOptions(nextBorrower).get("isolation level"));
                assertLockTimeoutReset(nextBorrower);
                if (changeIsolation) {
                    try (Statement statement = nextBorrower.createStatement()) {
                        statement.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
                    }
                }
                String expected = changeIsolation ? "repeatable read" : "serializable";
                for (int attempt = 0; attempt < 2; attempt++) {
                    UUID connectionId = ((ISQLServerConnection) nextBorrower).getClientConnectionId();
                    ResiliencyUtils.minimizeIdleNetworkTracker(nextBorrower);
                    ResiliencyUtils.killConnection(nextBorrower, connectionString, 0);
                    assertEquals(expected, ResiliencyUtils.getUserOptions(nextBorrower).get("isolation level"));
                    assertNotEquals(connectionId, ((ISQLServerConnection) nextBorrower).getClientConnectionId());
                    assertEquals(Connection.TRANSACTION_SERIALIZABLE, nextBorrower.getTransactionIsolation());
                    assertLockTimeoutReset(nextBorrower);
                }
            }
        } finally {
            pooled.close();
        }
    }

    private static void assertLockTimeoutReset(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet result = statement.executeQuery("SELECT @@LOCK_TIMEOUT")) {
            assertTrue(result.next());
            assertEquals(-1, result.getInt(1), "Recovery must not restore the previous borrower's resettable options");
        }
    }

    private static String isolationRecoveryUrl() {
        String url = TestUtils.addOrOverrideProperty(connectionString, "defaultTransactionIsolation", "SERIALIZABLE");
        url = TestUtils.addOrOverrideProperty(url, "connectRetryCount", "2");
        return TestUtils.addOrOverrideProperty(url, "connectRetryInterval", "1");
    }

    private static void assertIsolationPreservedDuringRecovery(Connection connection,
            boolean useSql) throws SQLException {
        assertEquals(Connection.TRANSACTION_SERIALIZABLE, connection.getTransactionIsolation());
        assertEquals("serializable", ResiliencyUtils.getUserOptions(connection).get("isolation level"));
        if (useSql) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
            }
        } else {
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
        }
        assertEquals("repeatable read", ResiliencyUtils.getUserOptions(connection).get("isolation level"));

        for (int attempt = 0; attempt < 2; attempt++) {
            UUID connectionId = ((ISQLServerConnection) connection).getClientConnectionId();
            ResiliencyUtils.minimizeIdleNetworkTracker(connection);
            ResiliencyUtils.killConnection(connection, connectionString, 0);
            assertEquals("repeatable read", ResiliencyUtils.getUserOptions(connection).get("isolation level"),
                    "Recovery must preserve the server's isolation, not replay the configured default");
            assertNotEquals(connectionId, ((ISQLServerConnection) connection).getClientConnectionId(),
                    "The assertion must run on a recovered physical connection");
            if (!useSql) {
                assertEquals(Connection.TRANSACTION_REPEATABLE_READ, connection.getTransactionIsolation());
            }
        }
    }

    private void testInvalidPropertyOverBrokenConnection(String prop, String val,
            String expectedErrMsg) throws SQLException {
        StringBuilder sb = new StringBuilder();
        sb.append(connectionString).append(";").append(prop).append("=").append(val).append(";");
        try (Connection c = ResiliencyUtils.getConnection(sb.toString())) {
            try (Statement s = c.createStatement()) {
                ResiliencyUtils.killConnection(c, connectionString, 0);
                s.executeQuery("SELECT 1");
                fail(TestResource.getResource("R_expectedExceptionNotThrown") + prop + "=" + val);
            }
        } catch (SQLException e) {
            assertTrue(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage(),
                    e.getMessage().matches(expectedErrMsg));
        }
    }

    @Test
    public void testRetryCount() throws SQLException {
        // fail immediately without retrying
        testInvalidPropertyOverBrokenConnection("connectRetryCount", "0", ".*");
        // Out of range, < 0
        testInvalidPropertyOverBrokenConnection("connectRetryCount",
                String.valueOf(ThreadLocalRandom.current().nextInt(Integer.MIN_VALUE, 0)),
                TestUtils.formatErrorMsg("R_invalidConnectRetryCount"));
        // Out of range, > 255
        testInvalidPropertyOverBrokenConnection("connectRetryCount",
                String.valueOf(ThreadLocalRandom.current().nextInt(256, Integer.MAX_VALUE)),
                TestUtils.formatErrorMsg("R_invalidConnectRetryCount"));
        // non-Integer types: boolean, float, double, string
        testInvalidPropertyOverBrokenConnection("connectRetryCount",
                String.valueOf(ThreadLocalRandom.current().nextBoolean()),
                TestUtils.formatErrorMsg("R_invalidConnectRetryCount"));
        testInvalidPropertyOverBrokenConnection("connectRetryCount",
                String.valueOf(ThreadLocalRandom.current().nextFloat()),
                TestUtils.formatErrorMsg("R_invalidConnectRetryCount"));
        testInvalidPropertyOverBrokenConnection("connectRetryCount",
                String.valueOf(ThreadLocalRandom.current().nextDouble()),
                TestUtils.formatErrorMsg("R_invalidConnectRetryCount"));
        testInvalidPropertyOverBrokenConnection("connectRetryCount",
                ResiliencyUtils.getRandomString(ResiliencyUtils.alpha, 15),
                TestUtils.formatErrorMsg("R_invalidConnectRetryCount"));
    }

    @Test
    public void testRetryInterval() throws SQLException {
        // Out of range, < 1
        testInvalidPropertyOverBrokenConnection("connectRetryInterval",
                String.valueOf(ThreadLocalRandom.current().nextInt(Integer.MIN_VALUE, 1)),
                TestUtils.formatErrorMsg("R_invalidConnectRetryInterval"));
        // Out of range, > 60
        testInvalidPropertyOverBrokenConnection("connectRetryInterval",
                String.valueOf(ThreadLocalRandom.current().nextInt(61, Integer.MAX_VALUE)),
                TestUtils.formatErrorMsg("R_invalidConnectRetryInterval"));
        // non-Integer types: boolean, float, double, string
        testInvalidPropertyOverBrokenConnection("connectRetryInterval",
                String.valueOf(ThreadLocalRandom.current().nextBoolean()),
                TestUtils.formatErrorMsg("R_invalidConnectRetryInterval"));
        testInvalidPropertyOverBrokenConnection("connectRetryInterval",
                String.valueOf(ThreadLocalRandom.current().nextFloat()),
                TestUtils.formatErrorMsg("R_invalidConnectRetryInterval"));
        testInvalidPropertyOverBrokenConnection("connectRetryInterval",
                String.valueOf(ThreadLocalRandom.current().nextDouble()),
                TestUtils.formatErrorMsg("R_invalidConnectRetryInterval"));
        testInvalidPropertyOverBrokenConnection("connectRetryInterval",
                ResiliencyUtils.getRandomString(ResiliencyUtils.alpha, 15),
                TestUtils.formatErrorMsg("R_invalidConnectRetryInterval"));
    }
}
