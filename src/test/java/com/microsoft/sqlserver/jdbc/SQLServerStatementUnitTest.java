/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.microsoft.sqlserver.testframework.Constants;


@Tag(Constants.xJDBC42)
public class SQLServerStatementUnitTest {
    private static Statement createStatement() throws SQLException {
        SQLServerConnection connection = mock(SQLServerConnection.class);
        when(connection.getResponseBuffering()).thenReturn("adaptive");
        return new SQLServerStatement(connection, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,
                SQLServerStatementColumnEncryptionSetting.USE_CONNECTION_SETTING);
    }

    @ParameterizedTest
    @ValueSource(strings = {"[table]", "[order details]", "[order]]items]", "[a.b]", "[a\"b]", "[a]]]"})
    public void enquoteIdentifierPreservesBracketedNames(String identifier) throws SQLException {
        try (Statement statement = createStatement()) {
            assertEquals(identifier, statement.enquoteIdentifier(identifier, false));
            assertEquals(identifier, statement.enquoteIdentifier(identifier, true));
        }
    }

    @Test
    public void enquoteIdentifierKeepsJdbcQuotingRules() throws SQLException {
        try (Statement statement = createStatement()) {
            assertEquals("orders", statement.enquoteIdentifier("orders", false));
            assertEquals("\"orders\"", statement.enquoteIdentifier("orders", true));
            assertEquals("\"order details\"", statement.enquoteIdentifier("order details", false));
            assertEquals("\"orders\"", statement.enquoteIdentifier("\"orders\"", true));
            assertThrows(SQLException.class, () -> statement.enquoteIdentifier("", false));
            assertThrows(SQLException.class, () -> statement.enquoteIdentifier("a\"b", false));
            assertThrows(NullPointerException.class, () -> statement.enquoteIdentifier(null, false));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"[]", "[unclosed", "unopened]", "[a]b]", "[a]]", "[dbo].[orders]"})
    public void enquoteIdentifierQuotesOtherBracketInputsAsOneName(String identifier) throws SQLException {
        try (Statement statement = createStatement()) {
            assertEquals("\"" + identifier + "\"", statement.enquoteIdentifier(identifier, false));
        }
    }

    @Test
    public void enquoteIdentifierChecksBracketedInputForNullCharactersAndLength() throws SQLException {
        try (Statement statement = createStatement()) {
            assertThrows(SQLException.class, () -> statement.enquoteIdentifier("[a\0b]", false));
            String name = String.join("", Collections.nCopies(126, "x"));
            String atLimit = "[" + name + "]";
            assertEquals(atLimit, statement.enquoteIdentifier(atLimit, false));
            assertThrows(SQLException.class, () -> statement.enquoteIdentifier("[" + name + "x]", false));
        }
    }
}
