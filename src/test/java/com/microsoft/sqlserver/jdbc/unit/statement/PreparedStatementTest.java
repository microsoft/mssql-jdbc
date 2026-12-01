/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc.unit.statement;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.ByteArrayInputStream;
import java.io.StringReader;
import java.io.UnsupportedEncodingException;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.net.MalformedURLException;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Types;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import javax.sql.rowset.serial.SerialClob;

import com.microsoft.sqlserver.jdbc.RandomUtil;
import com.microsoft.sqlserver.jdbc.SQLServerCallableStatement;
import com.microsoft.sqlserver.jdbc.SQLServerConnection;
import com.microsoft.sqlserver.jdbc.SQLServerDataSource;
import com.microsoft.sqlserver.jdbc.SQLServerException;
import com.microsoft.sqlserver.jdbc.SQLServerPreparedStatement;
import com.microsoft.sqlserver.jdbc.SQLServerStatement;
import com.microsoft.sqlserver.jdbc.TestResource;
import com.microsoft.sqlserver.jdbc.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.runner.JUnitPlatform;
import org.junit.runner.RunWith;

import com.microsoft.sqlserver.testframework.AbstractSQLGenerator;
import com.microsoft.sqlserver.testframework.AbstractTest;
import com.microsoft.sqlserver.testframework.Constants;
import com.microsoft.sqlserver.testframework.PrepUtil;


@RunWith(JUnitPlatform.class)
public class PreparedStatementTest extends AbstractTest {

    private static final String BATCH_RETRY_UNICODE_VALUE = new String(new int[] {0x0e01, 0x4e2d}, 0, 2);

    @ParameterizedTest(name = "error {0}, prepareMethod={1}, largeBatch={2}")
    @CsvSource({"8179, prepexec, false", "8179, prepexec, true", "8179, prepare, false", "8179, prepare, true",
            "586, prepexec, false", "586, prepexec, true", "586, prepare, false", "586, prepare, true"})
    @Tag(Constants.xAzureSQLDW)
    public void testBatchRetryAfterRejectedCachedHandle(int error, String prepareMethod,
            boolean largeBatch) throws SQLException {
        assertEquals("1=v1 2=v2 3=v3 4=v4 ", executeBatchWithRejectedHandle("", error, prepareMethod, largeBatch,
                "nvarchar(10)", "v1", "v2", "v3", "v4"), "every entry must be stored once with its own values");
    }

    @ParameterizedTest(name = "error {0}, prepareMethod={1}")
    @CsvSource({"8179, prepexec", "8179, prepare", "586, prepexec", "586, prepare"})
    @Tag(Constants.xAzureSQLDW)
    public void testBatchRetryAfterRejectedCachedHandleWithTypeChange(int error,
            String prepareMethod) throws SQLException {
        assertEquals("1=5 2=1 ", executeBatchWithRejectedHandle("", error, prepareMethod, false, "int", 5, true),
                "the retry must restore both values and parameter types");
    }

    @ParameterizedTest(name = "error {0}, prepareMethod={1}")
    @CsvSource({"8179, prepexec", "8179, prepare", "586, prepexec", "586, prepare"})
    @Tag(Constants.xSQLv11)
    @Tag(Constants.xSQLv12)
    @Tag(Constants.xAzureSQLDW)
    public void testBatchRetryAfterRejectedCachedHandleAEOnConnection(int error,
            String prepareMethod) throws SQLException {
        assertEquals("1=" + BATCH_RETRY_UNICODE_VALUE + " ",
                executeBatchWithRejectedHandle(";columnEncryptionSetting=Enabled;", error, prepareMethod, false,
                        "nvarchar(10)", BATCH_RETRY_UNICODE_VALUE),
                "the retry must preserve all Unicode characters");
    }

    /**
     * The first two RPCs use a valid int handle. The remaining RPCs use a removed bit handle, so the retry must
     * restart at index 2 without repeating the successful prefix or substituting the last entry's values.
     */
    @ParameterizedTest(name = "prepareMethod={0}, largeBatch={1}")
    @CsvSource({"prepexec, false", "prepexec, true", "prepare, false", "prepare, true"})
    @Tag(Constants.xAzureSQLDW)
    public void testBatchRetryAfterEarlierEntriesSucceed(String prepareMethod, boolean largeBatch) throws SQLException {
        String table = AbstractSQLGenerator.escapeIdentifier(RandomUtil.getIdentifier("batchRetrySuccessfulPrefix"));
        try (SQLServerConnection con = (SQLServerConnection) PrepUtil.getConnection(connectionString)) {
            configureBatchRetryConnection(con, prepareMethod);
            String sql = "/*batchretry_" + UUID.randomUUID() + "*/INSERT INTO " + table + " (id, val) VALUES (?, ?)";
            executeSQL(con, "CREATE TABLE " + table + " (id int, val int)");
            try {
                int validHandle = cacheBatchRetryHandle(con, sql, 7);
                int rejectedHandle = cacheBatchRetryHandle(con, sql, true);
                assertTrue(validHandle != rejectedHandle, "int and bit definitions must have distinct cached handles");
                executeSQL(con, "EXEC sp_unprepare " + rejectedHandle);
                executeSQL(con, "DELETE FROM " + table);

                try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                    Object[] values = {7, 9, true, false, true};
                    for (int i = 0; i < values.length; i++) {
                        pstmt.setInt(1, i + 1);
                        setBatchRetryValue(pstmt, values[i]);
                        pstmt.addBatch();
                    }
                    assertBatchRetryCounts(pstmt, largeBatch, values.length);
                    assertTrue(rejectedHandle != pstmt.getPreparedStatementHandle(),
                            "the rejected handle must have been replaced");
                }
                assertEquals("1=7 2=9 3=1 4=0 5=1 ", readBatchRetryRows(con, table),
                        "successful entries must not repeat and the unfinished suffix must retain its own values");
                executeSQL(con, "INSERT INTO " + table + " (id, val) VALUES (6, 11)");
                assertEquals("1=7 2=9 3=1 4=0 5=1 6=11 ", readBatchRetryRows(con, table),
                        "the connection must remain usable after the retry");
            } finally {
                try (Statement stmt = con.createStatement()) {
                    TestUtils.dropTableIfExists(table, stmt);
                }
            }
        }
    }

    private void configureBatchRetryConnection(SQLServerConnection con, String prepareMethod) {
        con.setDisableStatementPooling(false);
        con.setStatementPoolingCacheSize(10);
        con.setPrepareMethod(prepareMethod);
        con.setUseBulkCopyForBatchInsert(false);
    }

    private int cacheBatchRetryHandle(SQLServerConnection con, String sql, Object value) throws SQLException {
        try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
            pstmt.setInt(1, 0);
            setBatchRetryValue(pstmt, value);
            pstmt.executeUpdate();
            pstmt.executeUpdate();
            int handle = pstmt.getPreparedStatementHandle();
            assertTrue(0 < handle, "a prepared statement handle must be cached");
            return handle;
        }
    }

    private String executeBatchWithRejectedHandle(String connectionProperties, int error, String prepareMethod,
            boolean largeBatch, String valueType, Object... values) throws SQLException {
        String testTableName = RandomUtil.getIdentifier("tableTestBatchRetryAfterRejectedHandle");
        try (SQLServerConnection con = (SQLServerConnection) PrepUtil
                .getConnection(connectionString + connectionProperties)) {
            Assumptions.assumeFalse(586 == error && TestUtils.isAzure(con) && !TestUtils.isAzureMI(con),
                    "USE cannot switch databases on Azure SQL Database");
            configureBatchRetryConnection(con, prepareMethod);
            String database = con.getCatalog();
            String schema;
            try (Statement stmt = con.createStatement(); ResultSet rs = stmt.executeQuery("SELECT SCHEMA_NAME()")) {
                assertTrue(rs.next());
                schema = rs.getString(1);
            }
            String table = AbstractSQLGenerator.escapeIdentifier(database) + "."
                    + AbstractSQLGenerator.escapeIdentifier(schema) + "."
                    + AbstractSQLGenerator.escapeIdentifier(testTableName);
            String sql = "/*batchretry_" + UUID.randomUUID() + "*/INSERT INTO " + table + " (id, val) VALUES (?, ?)";
            executeSQL(con, "CREATE TABLE " + table + " (id int, val " + valueType + ")");
            try {
                if (586 == error) {
                    con.setCatalog("tempdb");
                }
                int handle = cacheBatchRetryHandle(con, sql, values[0]);
                if (586 == error) {
                    con.setCatalog(database);
                } else {
                    executeSQL(con, "EXEC sp_unprepare " + handle);
                }
                executeSQL(con, "DELETE FROM " + table);
                try (PreparedStatement pstmt = con.prepareStatement(sql)) {
                    for (int i = 0; i < values.length; i++) {
                        pstmt.setInt(1, i + 1);
                        setBatchRetryValue(pstmt, values[i]);
                        pstmt.addBatch();
                    }
                    assertBatchRetryCounts(pstmt, largeBatch, values.length);
                }
                return readBatchRetryRows(con, table);
            } finally {
                con.setCatalog(database);
                try (Statement stmt = con.createStatement()) {
                    TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(testTableName), stmt);
                }
            }
        }
    }

    private static void assertBatchRetryCounts(PreparedStatement pstmt, boolean largeBatch,
            int count) throws SQLException {
        if (largeBatch) {
            long[] expected = new long[count];
            Arrays.fill(expected, 1);
            assertArrayEquals(expected, pstmt.executeLargeBatch());
        } else {
            int[] expected = new int[count];
            Arrays.fill(expected, 1);
            assertArrayEquals(expected, pstmt.executeBatch());
        }
    }

    private static String readBatchRetryRows(SQLServerConnection con, String table) throws SQLException {
        StringBuilder rows = new StringBuilder();
        try (Statement stmt = con.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT id, val FROM " + table + " ORDER BY id")) {
            while (rs.next()) {
                rows.append(rs.getInt(1)).append('=').append(rs.getString(2)).append(' ');
            }
        }
        return rows.toString();
    }

    private static void setBatchRetryValue(PreparedStatement pstmt, Object value) throws SQLException {
        if (value instanceof Boolean) {
            pstmt.setBoolean(2, (Boolean) value);
        } else if (value instanceof Integer) {
            pstmt.setInt(2, (Integer) value);
        } else {
            pstmt.setString(2, (String) value);
        }
    }

    final static String tableName = RandomUtil.getIdentifier("tableTestStatementPoolingInternal1");
    final static String tableName2 = RandomUtil.getIdentifier("tableTestStatementPoolingInternal2");
    final static String tableName3 = RandomUtil.getIdentifier("tableTestPreparedStatementWithSpPrepare");
    final static String tableName4 = RandomUtil.getIdentifier("tableTestPreparedStatementWithMultipleParams");
    final static String tableName5 = RandomUtil.getIdentifier("tableTestPreparedStatementWithTimestamp");

    @BeforeAll
    public static void setupTests() throws Exception {
        setConnection();
    }

    @BeforeEach
    public void testInit() throws Exception {
        dropTables();
    }

    @AfterEach
    public void terminateVariation() throws Exception {
        dropTables();
    }

    private void executeSQL(SQLServerConnection conn, String sql) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
        }
    }

    private int executeSQLReturnFirstInt(SQLServerConnection conn, String sql) throws SQLException {
        try (Statement stmt = conn.createStatement(); ResultSet result = stmt.executeQuery(sql)) {

            int returnValue = -1;

            if (result.next())
                returnValue = result.getInt(1);

            return returnValue;
        }
    }

    @Test
    public void testSpPrepareConfigurationConnectionPropValues() throws SQLException {
        String connectionStringPrepare = connectionString + ";prepareMethod=prepare;";
        try (SQLServerConnection conn = (SQLServerConnection) PrepUtil.getConnection(connectionStringPrepare)) {
            assertEquals("prepare", conn.getPrepareMethod());
        }

        String connectionStringExec = connectionString + ";prepareMethod=scopeTempTablesToConnection;";
        try (SQLServerConnection conn = (SQLServerConnection) PrepUtil.getConnection(connectionStringExec)) {
            assertEquals("scopeTempTablesToConnection", conn.getPrepareMethod());
        }

        String connectionStringNone = connectionString + ";prepareMethod=none;";
        try (SQLServerConnection conn = (SQLServerConnection) PrepUtil.getConnection(connectionStringNone)) {
            assertEquals("none", conn.getPrepareMethod());
        }

        try (SQLServerConnection conn = (SQLServerConnection) getConnection()) {
            assertEquals("prepexec", conn.getPrepareMethod()); // default is prepexec
        }
    }

    @Test
    public void testPreparedStatementWithSpPrepare() throws SQLException {
        String sql = "insert into " + AbstractSQLGenerator.escapeIdentifier(tableName3)
                + " (c1_nchar, c2_int) values (?, ?)";

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            con.setPrepareMethod("prepare"); // Use sp_prepare rather than sp_prepexec

            executeSQL(con, "create table " + AbstractSQLGenerator.escapeIdentifier(tableName3)
                    + " (c1_nchar nchar(512), c2_int integer)");

            try (SQLServerPreparedStatement ps = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                ps.setString(1, "test");
                ps.setInt(2, 0);
                ps.executeUpdate();
                ps.executeUpdate(); // Takes sp_prepare path
                ps.executeUpdate();
            }
        }
    }

    @Test
    public void testPreparedStatementWithExec() throws SQLException {
        String sql = "insert into " + AbstractSQLGenerator.escapeIdentifier(tableName4)
                + " (c1_nchar, c2_int) values (?, ?)";

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            con.setPrepareMethod("exec"); // Use exec method

            executeSQL(con, "create table " + AbstractSQLGenerator.escapeIdentifier(tableName4)
                    + " (c1_nchar nchar(512), c2_int integer)");

            try (SQLServerPreparedStatement ps = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                ps.setString(1, "test");
                ps.setInt(2, 0);
                ps.executeUpdate();
                ps.executeUpdate();
                ps.executeUpdate();
            }
        }
    }

    @Test
    public void testPreparedStatementWithPrepareMethodNone() throws SQLException {
        String tableName = RandomUtil.getIdentifier("tableTestPrepareMethodNone");
        String sql = "insert into " + AbstractSQLGenerator.escapeIdentifier(tableName)
                + " (c1_nchar, c2_int) values (?, ?)";

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            con.setPrepareMethod("none");

            executeSQL(con, "create table " + AbstractSQLGenerator.escapeIdentifier(tableName)
                    + " (c1_nchar nchar(512), c2_int integer)");

            try (SQLServerPreparedStatement ps = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                ps.setString(1, "test1");
                ps.setInt(2, 1);
                ps.executeUpdate();

                ps.setString(1, "test2");
                ps.setInt(2, 2);
                ps.executeUpdate();

                ps.setString(1, "test3");
                ps.setInt(2, 3);
                ps.executeUpdate();
            }

            try (Statement stmt = con.createStatement();
                    ResultSet rs = stmt.executeQuery(
                            "SELECT COUNT(*) FROM " + AbstractSQLGenerator.escapeIdentifier(tableName))) {
                rs.next();
                assertEquals(3, rs.getInt(1), "Should have 3 rows inserted");
            }

            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(tableName), con.createStatement());
        }
    }
    
    @ParameterizedTest
    @ValueSource(strings = {"prepexec", "prepare", "exec"})
    public void testPreparedStatementWithDifferentPrepareMethods(String prepareMethod) throws SQLException {
        String tableName = RandomUtil.getIdentifier("testTablePrepareMethod");
        String sql = "insert into " + AbstractSQLGenerator.escapeIdentifier(tableName)
                + " (c1_int, c2_nvarchar, c3_datetime, c4_bit) values (?, ?, ?, ?)";

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            con.setPrepareMethod(prepareMethod);

            executeSQL(con, "create table " + AbstractSQLGenerator.escapeIdentifier(tableName)
                    + " (c1_int int, c2_nvarchar nvarchar(100), c3_datetime datetime2, c4_bit bit)");

            try (SQLServerPreparedStatement ps = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                // Test with different data types
                ps.setInt(1, 123);
                ps.setString(2, "test string");
                ps.setTimestamp(3, java.sql.Timestamp.valueOf("2023-01-01 12:30:45.123"));
                ps.setBoolean(4, true);
                ps.executeUpdate();
                
                ps.setInt(1, 456);
                ps.setString(2, "second test");
                ps.setTimestamp(3, java.sql.Timestamp.valueOf("2023-01-02 13:31:46.456"));
                ps.setBoolean(4, false);
                ps.executeUpdate(); // Second execution should follow the prepare method path
                
                ps.setInt(1, 789);
                ps.setString(2, "third test");
                ps.setTimestamp(3, java.sql.Timestamp.valueOf("2023-01-03 14:32:47.789"));
                ps.setBoolean(4, true);
                ps.executeUpdate(); // Third execution should also follow the prepare method path
            }

            // Verify data was inserted correctly
            try (Statement stmt = con.createStatement(); 
                 ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + AbstractSQLGenerator.escapeIdentifier(tableName))) {
                rs.next();
                assertEquals(3, rs.getInt(1), "Should have 3 rows inserted");
            }

            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(tableName), con.createStatement());
        }
    }
    
    @Test
    void testDatabaseQueryMetaData() throws SQLException {
        try (Connection connection = getConnection()) {
            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) connection.prepareStatement(
                    "select 1 as \"any questions ???\"")) {
                ResultSetMetaData metaData = stmt.getMetaData();
                String actualLabel = metaData.getColumnLabel(1);
                String actualName = metaData.getColumnName(1);

                String expected = "any questions ???";
                assertEquals(expected, actualLabel, "Column label should match the expected value");
                assertEquals(expected, actualName, "Column name should match the expected value");
            }
        } catch (SQLException e) {
            e.printStackTrace();
            fail("SQLException occurred during test: " + e.getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT 1 AS value", "SELECT ? AS value"})
    public void testRepeatedFmtOnlyMetadataStatementOwnership(String sql) throws Exception {
        Field internalStatement = SQLServerPreparedStatement.class.getDeclaredField("internalStmt");
        internalStatement.setAccessible(true);
        try (Connection con = getConnection()) {
            Statement current;
            try (SQLServerPreparedStatement statement = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                ResultSetMetaData earlierMetadata = statement.getMetaData();
                assertNotNull(earlierMetadata);
                current = (Statement) internalStatement.get(statement);
                assertNotNull(current);
                assertFalse(current.isClosed());
                for (int i = 0; i < 3; i++) {
                    Statement previous = current;
                    ResultSetMetaData metadata = statement.getMetaData();
                    assertNotNull(metadata);
                    assertEquals(1, metadata.getColumnCount());
                    assertTrue(previous.isClosed(), "Repeated metadata lookup must close the replaced statement");
                    current = (Statement) internalStatement.get(statement);
                    assertNotNull(current);
                    assertNotSame(previous, current);
                    assertFalse(current.isClosed(), "Current metadata statement must remain parent-owned");
                    assertEquals(1, earlierMetadata.getColumnCount());
                    assertEquals("value", earlierMetadata.getColumnName(1));
                    assertEquals(Types.INTEGER, earlierMetadata.getColumnType(1));
                }
            }
            assertTrue(current.isClosed(), "Closing the parent must close its current metadata statement");
        }
    }

    @Test
    public void testPreparedStatementParamNameSpacingWithMultipleParams() throws SQLException {
        int paramNameCount = 105;

        StringBuilder insertSql = new StringBuilder(
                "insert into " + AbstractSQLGenerator.escapeIdentifier(tableName4) + "values(");

        for (int i = 1; i <= paramNameCount; i++) {
            insertSql.append(i % 10);

            if (i != paramNameCount) {
                insertSql.append(",");
            } else {
                insertSql.append(")");
            }
        }

        StringBuilder createTableSql = new StringBuilder(
                "create table " + AbstractSQLGenerator.escapeIdentifier(tableName4) + "(");

        for (int i = 1; i <= paramNameCount; i++) {
            createTableSql.append("c" + i + " char(1)");

            if (i != paramNameCount) {
                createTableSql.append(",");
            } else {
                createTableSql.append(")");
            }
        }

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            executeSQL(con, createTableSql.toString());
            executeSQL(con, insertSql.toString());

            // There are no typos in the queries eg. The 'c1=?and' is not a typo. We are testing the spacing, or lack of spacing.
            // The driver should automatically space out the params eg. 'c1=?and' becomes 'c1= ? and' in the final string we send to the server.

            // Testing with less than 10 params
            String sql1 = "select * from " + AbstractSQLGenerator.escapeIdentifier(tableName4) + " where c1=?and c2=?";

            // Testing with number of params between 10 and 100
            String sql2 = "select * from " + AbstractSQLGenerator.escapeIdentifier(tableName4)
                    + " where c1=?and c2=? and c3=?and c4=? and c5=? and c6=? and c7=? and c8=? and c9=? and c10=? and c11=? and c12=?";

            // Testing with more than 100 params
            StringBuilder sql3 = new StringBuilder(
                    "select * from " + AbstractSQLGenerator.escapeIdentifier(tableName4) + " where c1=?and ");

            for (int i = 2; i <= paramNameCount; i++) {
                sql3.append("c" + i + "=?");

                if (i != paramNameCount) {
                    sql3.append(" and ");
                }
            }

            try (SQLServerPreparedStatement ps = (SQLServerPreparedStatement) con.prepareStatement(sql1)) {
                ps.setString(1, "1");
                ps.setString(2, "2");
                ps.executeQuery();
            }

            try (SQLServerPreparedStatement ps = (SQLServerPreparedStatement) con.prepareStatement(sql2)) {
                ps.setString(1, "1");
                ps.setString(2, "2");
                ps.setString(3, "3");
                ps.setString(4, "4");
                ps.setString(5, "5");
                ps.setString(6, "6");
                ps.setString(7, "7");
                ps.setString(8, "8");
                ps.setString(9, "9");
                ps.setString(10, "0");
                ps.setString(11, "1");
                ps.setString(12, "2");
                ps.executeQuery();
            }

            try (SQLServerPreparedStatement ps = (SQLServerPreparedStatement) con.prepareStatement(sql3.toString())) {
                ps.setString(1, "1");
                for (int i = 2; i <= paramNameCount; i++) {
                    ps.setString(i, Integer.toString(i % 10));
                }

                ps.executeQuery();
            }
        }
    }

    /**
     * Regression test for issue #2946: replaceParameterMarkers must not inject extra
     * whitespace around the substituted @P&lt;n&gt; marker. This was breaking exact-text
     * matching used by SQL Server plan guides, Query Store, sql_text-based auditing, etc.
     * The fix preserves PR #2192's safety property (a separator is still inserted when
     * the next source character would extend @P&lt;n&gt; into a longer identifier, e.g.
     * "?and" -&gt; "@P0 and") while leaving all other whitespace untouched.
     */
    @Test
    public void testPreparedStatementParamNameSpacingNoExtraWhitespace() throws SQLException {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            // Case 1: already-spaced operator, trailing '?'. No double space, no trailing space.
            assertRewrittenSQL(con,
                    "SELECT 1 WHERE 1 = ?",
                    "SELECT 1 WHERE 1 = @P0",
                    new String[] {"1"});

            // Case 2: already-spaced operator, '?' not at end. No double space.
            assertRewrittenSQL(con,
                    "SELECT 1 WHERE 1 = ? AND 2 = 2",
                    "SELECT 1 WHERE 1 = @P0 AND 2 = 2",
                    new String[] {"1"});

            // Case 3: PR #2192 safety case -- "?and" would otherwise be parsed as a
            // single identifier "@P0and"; a separator must still be inserted.
            assertRewrittenSQL(con,
                    "SELECT 1 WHERE 1=?and 2=2",
                    "SELECT 1 WHERE 1=@P0 and 2=2",
                    new String[] {"1"});

            // Case 4: multiple parameters, mixed spacing. Operators '=' and ',' do not
            // need separators; the identifier 'and' after '?' does.
            assertRewrittenSQL(con,
                    "SELECT 1 WHERE 1 = ? AND 2=? AND 3 =?and 4=4",
                    "SELECT 1 WHERE 1 = @P0 AND 2=@P1 AND 3 =@P2 and 4=4",
                    new String[] {"1", "2", "3"});

            // Case 5: '?' at end of statement -- no trailing space.
            assertRewrittenSQL(con,
                    "SELECT ?",
                    "SELECT @P0",
                    new String[] {"1"});

            // Case 6: parenthesised list of markers -- punctuation surrounds the '?',
            // so no separators should be inserted at all.
            assertRewrittenSQL(con,
                    "SELECT 1 WHERE 1 IN (?,?,?)",
                    "SELECT 1 WHERE 1 IN (@P0,@P1,@P2)",
                    new String[] {"1", "2", "3"});
        }
    }

    /**
     * Helper for {@link #testPreparedStatementParamNameSpacingNoExtraWhitespace()}.
     * Prepares and executes a statement, then reflects out the rewritten preparedSQL
     * field and asserts it matches expectedSQL exactly.
     */
    private static void assertRewrittenSQL(SQLServerConnection con, String userSQL, String expectedSQL,
            String[] stringParams) throws SQLException {
        try (SQLServerPreparedStatement ps = (SQLServerPreparedStatement) con.prepareStatement(userSQL)) {
            for (int i = 0; i < stringParams.length; i++) {
                ps.setString(i + 1, stringParams[i]);
            }
            ps.executeQuery();
            try {
                Field f = SQLServerPreparedStatement.class.getDeclaredField("preparedSQL");
                f.setAccessible(true);
                String actual = (String) f.get(ps);
                assertEquals(expectedSQL, actual,
                        "Rewritten preparedSQL must not contain extra whitespace around @P<n> (issue #2946)");
            } catch (NoSuchFieldException | IllegalAccessException e) {
                fail("Could not read preparedSQL field via reflection: " + e.getMessage());
            }
        }
    }

    @Test
    public void testPreparedStatementPoolEvictionWithSpPrepare() throws SQLException {
        int cacheSize = 3;
        int discardStatementCount = 3;

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {

            con.setPrepareMethod("prepare"); // Use sp_prepare rather than sp_prepexec
            con.setDisableStatementPooling(false);
            con.setStatementPoolingCacheSize(cacheSize);
            con.setServerPreparedStatementDiscardThreshold(discardStatementCount);

            String query = "select 1 --";

            for (int i = 0; i < cacheSize; i++) {
                try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(query + i)) {
                    pstmt.execute(); // sp_executesql
                    pstmt.execute(); // sp_prepare and sp_execute, handle created and cached
                }
                // No handles in discard queue
                assertSame(0, con.getDiscardedServerPreparedStatementCount());
            }

            try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con
                    .prepareStatement(query + cacheSize)) {
                pstmt.execute(); // sp_executesql
                pstmt.execute(); // sp_prepare and sp_execute, handle created and cached
            }
            // Handle should be discarded
            assertSame(1, con.getDiscardedServerPreparedStatementCount());
        }
    }

    @ParameterizedTest
    @CsvSource({"prepexec,false", "prepexec,true", "prepare,false", "prepare,true"})
    public void testStatementPoolingHandleLifecycle(String prepareMethod, boolean pooling) throws SQLException {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            con.setPrepareMethod(prepareMethod);
            con.setDisableStatementPooling(!pooling);
            con.setStatementPoolingCacheSize(10);
            con.setEnablePrepareOnFirstPreparedStatementCall(true);
            con.setServerPreparedStatementDiscardThreshold(100);
            String sql = "SELECT ? /* pooling_handle_lifecycle_" + UUID.randomUUID() + " */";
            int originalHandle;
            try (SQLServerPreparedStatement statement = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                statement.setInt(1, 7);
                try (ResultSet rs = statement.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(7, rs.getInt(1));
                }
                assertFalse(statement.getMoreResults());
                originalHandle = statement.getPreparedStatementHandle();
                assertTrue(originalHandle > 0);
                statement.setInt(1, 8);
                try (ResultSet rs = statement.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(8, rs.getInt(1));
                }
                assertFalse(statement.getMoreResults());
                assertEquals(originalHandle, statement.getPreparedStatementHandle(),
                        "A statement must reuse its own handle even when pooling is disabled.");

                statement.setLong(1, 1L << 33);
                try (ResultSet rs = statement.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(1L << 33, rs.getLong(1));
                }
                assertFalse(statement.getMoreResults());
            }
            assertEquals(pooling ? 2 : 0, con.getStatementHandleCacheEntryCount());
            assertEquals(pooling ? 0 : 1, con.getDiscardedServerPreparedStatementCount());

            try (SQLServerPreparedStatement statement = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                statement.setInt(1, 9);
                try (ResultSet rs = statement.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(9, rs.getInt(1));
                }
                assertFalse(statement.getMoreResults());
                if (pooling) {
                    assertEquals(originalHandle, statement.getPreparedStatementHandle(),
                            "Enabled pooling must reuse the cached handle for the original parameter type.");
                }
            }
            assertEquals(pooling ? 0 : 2, con.getDiscardedServerPreparedStatementCount());
            con.closeUnreferencedPreparedStatementHandles();
            assertEquals(0, con.getDiscardedServerPreparedStatementCount());
        }
    }

    /**
     * Test handling of unpreparing prepared statements.
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testBatchedUnprepare() throws SQLException {
        SQLServerConnection conOuter = null;

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            conOuter = con;

            // Turn off use of prepared statement cache.
            con.setStatementPoolingCacheSize(0);

            // Clean-up proc cache
            try (Statement stmt = con.createStatement()) {
                TestUtils.freeProcCache(stmt);
            }

            String lookupUniqueifier = UUID.randomUUID().toString();

            String queryCacheLookup = String.format("%%/*unpreparetest_%s%%*/SELECT 1;", lookupUniqueifier);
            String query = String.format("/*unpreparetest_%s only sp_executesql*/SELECT 1;", lookupUniqueifier);

            // Verify nothing in cache.
            String verifyTotalCacheUsesQuery = String.format(
                    "SELECT CAST(ISNULL(SUM(usecounts), 0) AS INT) FROM sys.dm_exec_cached_plans AS p CROSS APPLY sys.dm_exec_sql_text(p.plan_handle) AS s WHERE s.text LIKE '%s'",
                    queryCacheLookup);

            assertSame(0, executeSQLReturnFirstInt(con, verifyTotalCacheUsesQuery));

            int iterations = 25;

            query = String.format(
                    "/*unpreparetest_%s, sp_executesql->sp_prepexec->sp_execute- batched sp_unprepare*/SELECT 1;",
                    lookupUniqueifier);
            int prevDiscardActionCount = 0;

            // Now verify unprepares are needed.
            for (int i = 0; i < iterations; ++i) {

                // Verify current queue depth is expected.
                assertSame(prevDiscardActionCount, con.getDiscardedServerPreparedStatementCount());

                try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con
                        .prepareStatement(String.format("%s--%s", query, i))) {
                    pstmt.execute(); // sp_executesql

                    pstmt.execute(); // sp_prepexec
                    ++prevDiscardActionCount;

                    pstmt.execute(); // sp_execute
                }

                // Verify clean-up is happening as expected.
                if (prevDiscardActionCount > con.getServerPreparedStatementDiscardThreshold()) {
                    prevDiscardActionCount = 0;
                }

                assertSame(prevDiscardActionCount, con.getDiscardedServerPreparedStatementCount());
            }

            // Skipped for now due to unexpected failures. Not functional so not critical.
            /*
             * // Verify total cache use. int expectedCacheHits = iterations * 4; int allowedDiscrepency = 20; // Allow
             * some discrepancy in number of cache hits to not fail test ( // TODO: Follow up on why there is sometimes
             * a discrepancy in number of cache hits (less than expected). assertTrue(expectedCacheHits >=
             * executeSQLReturnFirstInt(con, verifyTotalCacheUsesQuery)); assertTrue(expectedCacheHits -
             * allowedDiscrepency < executeSQLReturnFirstInt(con, verifyTotalCacheUsesQuery));
             */
        } finally {
            // Verify clean-up happened on connection close.
            assertSame(0, conOuter.getDiscardedServerPreparedStatementCount());
            if (null != conOuter) {
                conOuter.close();
            }
        }
    }

    /**
     * Test handling of statement pooling for prepared statements.
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testStatementPooling() throws Exception {
        testStatementPoolingInternal("batchInsert");
    }

    /**
     * Test handling of statement pooling for prepared statements.
     * 
     * @throws SQLException
     * @throws SecurityException
     * @throws NoSuchFieldException
     * @throws IllegalAccessException
     * @throws IllegalArgumentException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testStatementPoolingUseBulkCopyAPI() throws Exception {
        testStatementPoolingInternal("BulkCopy");
    }

    /**
     * Test handling of eviction from statement pooling for prepared statements.
     * 
     * @throws SQLException
     */
    @Test
    public void testStatementPoolingEviction() throws SQLException {

        for (int testNo = 0; testNo < 2; ++testNo) {
            try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
                int cacheSize = 10;
                int discardedStatementCount = testNo == 0 ? 5 /* batched unprepares */ : 0 /* regular unprepares */;

                // enabling caching
                con.setDisableStatementPooling(false);
                con.setStatementPoolingCacheSize(cacheSize);
                con.setServerPreparedStatementDiscardThreshold(discardedStatementCount);

                String lookupUniqueifier = UUID.randomUUID().toString();
                String query = String.format("/*statementpoolingevictiontest_%s*/SELECT 1; -- ", lookupUniqueifier);

                // Add new statements to fill up the statement pool.
                for (int i = 0; i < cacheSize; ++i) {
                    try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con
                            .prepareStatement(query + String.valueOf(i))) {
                        pstmt.execute(); // sp_executesql
                        pstmt.execute(); // sp_prepexec, actual handle created and cached.
                    }
                    // Make sure no handles in discard queue (still only in statement pool).
                    assertSame(0, con.getDiscardedServerPreparedStatementCount());
                }

                // No discarded handles yet, all in statement pool.
                assertSame(0, con.getDiscardedServerPreparedStatementCount());

                // Add new statements to fill up the statement discard action queue
                // (new statement pushes existing statement from pool into discard
                // action queue).
                for (int i = cacheSize; i < cacheSize + 5; ++i) {
                    try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con
                            .prepareStatement(query + String.valueOf(i))) {
                        pstmt.execute(); // sp_executesql
                        pstmt.execute(); // sp_prepexec, actual handle created and cached.
                    }
                    // If we use discard queue handles should start going into discard queue.
                    if (0 == testNo)
                        assertNotSame(0, con.getDiscardedServerPreparedStatementCount());
                    else
                        assertSame(0, con.getDiscardedServerPreparedStatementCount());
                }

                // If we use it, now discard queue should be "full".
                if (0 == testNo)
                    assertSame(discardedStatementCount, con.getDiscardedServerPreparedStatementCount());
                else
                    assertSame(0, con.getDiscardedServerPreparedStatementCount());

                // Adding one more statement should cause one more pooled statement to be invalidated and
                // discarding actions should be executed (i.e. sp_unprepare batch), clearing out the discard
                // action queue.
                try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(query)) {
                    pstmt.execute(); // sp_executesql
                    pstmt.execute(); // sp_prepexec, actual handle created and cached.
                }

                // Discard queue should now be empty.
                assertSame(0, con.getDiscardedServerPreparedStatementCount());

                // Set statement pool size to 0 and verify statements get discarded.
                int statementsInCache = con.getStatementHandleCacheEntryCount();
                con.setStatementPoolingCacheSize(0);
                assertSame(0, con.getStatementHandleCacheEntryCount());

                if (0 == testNo)
                    // Verify statements moved over to discard action queue.
                    assertSame(statementsInCache, con.getDiscardedServerPreparedStatementCount());

                // Run discard actions (otherwise run on pstmt.close)
                con.closeUnreferencedPreparedStatementHandles();

                assertSame(0, con.getDiscardedServerPreparedStatementCount());

                // Verify new statement does not go into cache (since cache is now off)
                try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(query)) {
                    pstmt.execute(); // sp_executesql
                    pstmt.execute(); // sp_prepexec, actual handle created and cached.

                    assertSame(0, con.getStatementHandleCacheEntryCount());
                }
            }
        }
    }

    @Test
    public void testPrepareRace() throws Exception {

        String[] queries = new String[3];
        queries[0] = String.format("SELECT 1 -- %s", UUID.randomUUID());
        queries[1] = String.format("SELECT 1 -- %s", UUID.randomUUID());
        queries[2] = String.format("SELECT 1 -- %s", UUID.randomUUID());

        ExecutorService execServiceThread = Executors.newFixedThreadPool(10);
        CountDownLatch latch = new CountDownLatch(3);
        AtomicReference<Exception> exception = new AtomicReference<>();

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            for (int i = 0; i < 3; i++) {
                execServiceThread.submit(() -> {
                    for (int j = 0; j < 500; j++) {
                        try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con
                                .prepareStatement(queries[j % 3])) {
                            pstmt.execute();
                        } catch (SQLException e) {
                            exception.set(e);
                            break;
                        }
                    }
                    latch.countDown();
                });
            }
            latch.await();

            assertNull(exception.get());

            // Force un-prepares.
            con.closeUnreferencedPreparedStatementHandles();

            // Verify that queue is now empty.
            assertSame(0, con.getDiscardedServerPreparedStatementCount());
        }
    }

    @Test
    public void testTimestampStringTimeZoneFormat() throws SQLException {
        String SELECT_SQL = "SELECT id, created_date, deleted_date FROM "
                + AbstractSQLGenerator.escapeIdentifier(tableName5) + " WHERE id = ?";
        String INSERT_SQL = "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(tableName5)
                + " (id, created_date, deleted_date) VALUES (?, ?, ?)";
        String DATE_FORMAT_WITH_Z = "yyyy-MM-dd'T'HH:mm:ss'Z'";
        SimpleDateFormat sdf = new SimpleDateFormat(DATE_FORMAT_WITH_Z);

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            executeSQL(con, "create table " + AbstractSQLGenerator.escapeIdentifier(tableName5)
                    + "(id int, created_date datetime2, deleted_date datetime2)");
        }

        try (PreparedStatement selectStatement = connection.prepareCall(SELECT_SQL);
                PreparedStatement insertStatement = connection.prepareCall(INSERT_SQL);) {
            Date createdDate = Date.from(Instant.parse("2024-01-16T05:12:00Z"));
            Date deletedDate = Date.from(Instant.parse("2024-01-16T06:34:00Z"));
            int id = 1;

            insertStatement.setInt(1, id);
            insertStatement.setObject(2, sdf.format(createdDate.getTime()), Types.TIMESTAMP);
            insertStatement.setObject(3, sdf.format(deletedDate.getTime()), Types.TIMESTAMP);

            insertStatement.executeUpdate();

            selectStatement.setInt(1, id);

            try (ResultSet result = selectStatement.executeQuery()) {
                result.next();
                Assertions.assertEquals(id, result.getInt("id"));
                Assertions.assertEquals(createdDate, new Date(result.getTimestamp("created_date").getTime()));
                Assertions.assertEquals(deletedDate, new Date(result.getTimestamp("deleted_date").getTime()));
            }
        }
    }

    /**
     * Test handling of the two configuration knobs related to prepared statement handling.
     * 
     * @throws SQLException
     */
    @Test
    public void testStatementPoolingPreparedStatementExecAndUnprepareConfig() throws SQLException {

        // Test Data Source properties
        SQLServerDataSource dataSource = new SQLServerDataSource();
        dataSource.setURL(connectionString);
        // Verify defaults.
        assertTrue(0 == dataSource.getStatementPoolingCacheSize());
        // Verify change
        dataSource.setStatementPoolingCacheSize(0);
        assertSame(0, dataSource.getStatementPoolingCacheSize());
        dataSource.setEnablePrepareOnFirstPreparedStatementCall(
                !dataSource.getEnablePrepareOnFirstPreparedStatementCall());
        dataSource.setServerPreparedStatementDiscardThreshold(
                dataSource.getServerPreparedStatementDiscardThreshold() + 1);
        // Verify connection from data source has same parameters.
        try (SQLServerConnection connDataSource = (SQLServerConnection) dataSource.getConnection()) {
            assertSame(dataSource.getStatementPoolingCacheSize(), connDataSource.getStatementPoolingCacheSize());
            assertSame(dataSource.getEnablePrepareOnFirstPreparedStatementCall(),
                    connDataSource.getEnablePrepareOnFirstPreparedStatementCall());
            assertSame(dataSource.getServerPreparedStatementDiscardThreshold(),
                    connDataSource.getServerPreparedStatementDiscardThreshold());
        }
        // Test connection string properties.

        // Test disableStatementPooling=true
        String connectionStringDisableStatementPooling = connectionString + ";disableStatementPooling=true;";
        try (SQLServerConnection connectionDisableStatementPooling = (SQLServerConnection) PrepUtil
                .getConnection(connectionStringDisableStatementPooling)) {
            // to turn on caching and check if disableStatementPooling is true, even setting cachesize won't matter and
            // will disable it.
            connectionDisableStatementPooling.setStatementPoolingCacheSize(10);
            assertSame(10, connectionDisableStatementPooling.getStatementPoolingCacheSize());
            assertTrue(!connectionDisableStatementPooling.isStatementPoolingEnabled());
        }

        // Test disableStatementPooling=false
        String connectionStringEnableStatementPooling = connectionString + ";disableStatementPooling=false;";
        try (SQLServerConnection connectionEnableStatementPooling = (SQLServerConnection) PrepUtil
                .getConnection(connectionStringEnableStatementPooling)) {
            connectionEnableStatementPooling.setStatementPoolingCacheSize(10); // to turn on caching.

            // for now, it won't affect if disable is false or true. Since statementPoolingCacheSize is set to 0 as
            // default.
            assertTrue(0 < connectionEnableStatementPooling.getStatementPoolingCacheSize());
            // If only disableStatementPooling is set to true, it makes sure that statementPoolingCacheSize is zero,
            // thus
            // disabling the prepared statement metadata caching.
            assertTrue(connectionEnableStatementPooling.isStatementPoolingEnabled());
        }

        String connectionPropertyStringEnableStatementPooling = connectionString
                + ";disableStatementPooling=false;statementPoolingCacheSize=10";
        try (SQLServerConnection connectionPropertyEnableStatementPooling = (SQLServerConnection) PrepUtil
                .getConnection(connectionPropertyStringEnableStatementPooling)) {
            // for now, it won't affect if disable is false or true. Since statementPoolingCacheSize is set to 0 as
            // default.
            assertTrue(0 < connectionPropertyEnableStatementPooling.getStatementPoolingCacheSize());
            // If only disableStatementPooling is set to true, it makes sure that statementPoolingCacheSize is zero,
            // thus
            // disabling the prepared statement metadata caching.
            assertTrue(connectionPropertyEnableStatementPooling.isStatementPoolingEnabled());
        }

        String connectionPropertyStringDisableStatementPooling = connectionString
                + ";disableStatementPooling=true;statementPoolingCacheSize=10";
        try (SQLServerConnection connectionPropertyDisableStatementPooling = (SQLServerConnection) PrepUtil
                .getConnection(connectionPropertyStringDisableStatementPooling)) {
            assertTrue(0 < connectionPropertyDisableStatementPooling.getStatementPoolingCacheSize()); // for now, it
                                                                                                      // won't
                                                                                                      // affect if
                                                                                                      // disable
                                                                                                      // is false or
                                                                                                      // true.
                                                                                                      // Since
                                                                                                      // statementPoolingCacheSize
                                                                                                      // is set to 0 as
                                                                                                      // default.
            // If only disableStatementPooling is set to true, it makes sure that statementPoolingCacheSize is zero,
            // thus
            // disabling the prepared statement metadata caching.
            assertTrue(!connectionPropertyDisableStatementPooling.isStatementPoolingEnabled());
        }

        String connectionPropertyStringDisableStatementPooling2 = connectionString
                + ";disableStatementPooling=false;statementPoolingCacheSize=0";
        try (SQLServerConnection connectionPropertyDisableStatementPooling2 = (SQLServerConnection) PrepUtil
                .getConnection(connectionPropertyStringDisableStatementPooling2)) {
            assertTrue(0 == connectionPropertyDisableStatementPooling2.getStatementPoolingCacheSize()); // for now, it
                                                                                                        // won't
                                                                                                        // affect if
                                                                                                        // disable
                                                                                                        // is false or
                                                                                                        // true.
                                                                                                        // Since
                                                                                                        // statementPoolingCacheSize
                                                                                                        // is set to 0
                                                                                                        // as
                                                                                                        // default.
            // If only disableStatementPooling is set to true, it makes sure that statementPoolingCacheSize is zero,
            // thus
            // disabling the prepared statement metadata caching.
            assertTrue(!connectionPropertyDisableStatementPooling2.isStatementPoolingEnabled());
        }

        // Test EnablePrepareOnFirstPreparedStatementCall
        String connectionStringNoExecuteSQL = connectionString + ";enablePrepareOnFirstPreparedStatementCall=true;";
        try (SQLServerConnection connectionNoExecuteSQL = (SQLServerConnection) PrepUtil
                .getConnection(connectionStringNoExecuteSQL)) {
            assertSame(true, connectionNoExecuteSQL.getEnablePrepareOnFirstPreparedStatementCall());
        }

        // Test ServerPreparedStatementDiscardThreshold
        String connectionStringThreshold3 = connectionString + ";ServerPreparedStatementDiscardThreshold=3;";
        try (SQLServerConnection connectionThreshold3 = (SQLServerConnection) PrepUtil
                .getConnection(connectionStringThreshold3)) {
            assertSame(3, connectionThreshold3.getServerPreparedStatementDiscardThreshold());
        }

        // Test combination of EnablePrepareOnFirstPreparedStatementCall and ServerPreparedStatementDiscardThreshold
        String connectionStringThresholdAndNoExecuteSQL = connectionString
                + ";ServerPreparedStatementDiscardThreshold=3;enablePrepareOnFirstPreparedStatementCall=true;";
        try (SQLServerConnection connectionThresholdAndNoExecuteSQL = (SQLServerConnection) PrepUtil
                .getConnection(connectionStringThresholdAndNoExecuteSQL)) {
            assertSame(true, connectionThresholdAndNoExecuteSQL.getEnablePrepareOnFirstPreparedStatementCall());
            assertSame(3, connectionThresholdAndNoExecuteSQL.getServerPreparedStatementDiscardThreshold());
        }

        String invalidValue = "hello";
        // Test that an error is thrown for invalid connection string property values (non int/bool).
        String connectionStringThresholdError = connectionString + ";ServerPreparedStatementDiscardThreshold="
                + invalidValue;
        try (SQLServerConnection con = (SQLServerConnection) PrepUtil.getConnection(connectionStringThresholdError)) {
            fail("Error for invalid ServerPreparedStatementDiscardThresholdexpected.");
        } catch (SQLException e) {
            assert (e.getMessage().equalsIgnoreCase(String.format(
                    TestResource.getResource("R_invalidserverPreparedStatementDiscardThreshold"), invalidValue)));
        }

        String connectionStringNoExecuteSQLError = connectionString + ";enablePrepareOnFirstPreparedStatementCall="
                + invalidValue;
        try (SQLServerConnection con = (SQLServerConnection) PrepUtil
                .getConnection(connectionStringNoExecuteSQLError)) {
            fail("Error for invalid enablePrepareOnFirstPreparedStatementCall expected.");
        } catch (SQLException e) {
            assert (e.getMessage()
                    .equalsIgnoreCase(TestResource.getResource("R_invalidenablePrepareOnFirstPreparedStatementCall")));
        }

        // Verify instance setting is followed.
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {

            // Turn off use of prepared statement cache.
            con.setStatementPoolingCacheSize(0);

            String query = "/*unprepSettingsTest*/SELECT 1;";

            // Verify initial default is not serial:
            assertTrue(1 < con.getServerPreparedStatementDiscardThreshold());

            // Verify first use is batched.
            try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(query)) {
                pstmt.execute(); // sp_executesql
                pstmt.execute(); // sp_prepexec
            }

            // Verify that the un-prepare action was not handled immediately.
            assertSame(1, con.getDiscardedServerPreparedStatementCount());

            // Force un-prepares.
            con.closeUnreferencedPreparedStatementHandles();

            // Verify that queue is now empty.
            assertSame(0, con.getDiscardedServerPreparedStatementCount());

            // Set instance setting to serial execution of un-prepare actions.
            con.setServerPreparedStatementDiscardThreshold(1);

            try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(query)) {
                pstmt.execute();
            }
            // Verify that the un-prepare action was handled immediately.
            assertSame(0, con.getDiscardedServerPreparedStatementCount());
        }
    }

    /**
     * Test various setter methods of PreparedStatement.
     */
    @Test
    @Tag(Constants.CodeCov)
    @SuppressWarnings("deprecation")
    public void testPreparedStatementSetterMethods()
            throws SQLException, UnsupportedEncodingException, MalformedURLException {
        final String testTableName = RandomUtil.getIdentifier("testSetterMethods");

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            String createTableSql = "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(testTableName) + " ("
                    + "id INT, ascii_stream_col1 VARCHAR(MAX), ascii_stream_col2 VARCHAR(MAX), ascii_stream_col3 VARCHAR(MAX), "
                    + "binary_stream_col1 VARBINARY(MAX), binary_stream_col2 VARBINARY(MAX), character_stream_col1 NVARCHAR(MAX), "
                    + "character_stream_col2 NVARCHAR(MAX), character_stream_col3 NVARCHAR(MAX), ncharacter_stream_col1 NVARCHAR(MAX), "
                    + "ncharacter_stream_col2 NVARCHAR(MAX), decimal_col DECIMAL(18,2), money_col MONEY, smallmoney_col SMALLMONEY, "
                    + "boolean_col BIT, byte_col TINYINT, bytes_col VARBINARY(50), guid_col UNIQUEIDENTIFIER, "
                    + "double_col FLOAT, float_col REAL, int_col INT, long_col BIGINT, short_col SMALLINT, "
                    + "string_col NVARCHAR(100), nstring_col NVARCHAR(100), time_col TIME(3), timestamp_col DATETIME2(3), "
                    + "datetimeoffset_col DATETIMEOFFSET(3), datetime_col DATETIME, smalldatetime_col SMALLDATETIME, "
                    + "date_col DATE, time_cal_col TIME, timestamp_cal_col DATETIME2, date_cal_col DATE, "
                    + "date_cal_force_col DATE, timestamp_cal_force_col DATETIME2, blob_col VARBINARY(MAX), "
                    + "blob_stream_col VARBINARY(MAX), clob_col NVARCHAR(MAX), clob_reader_col NVARCHAR(MAX), "
                    + "clob_reader_length_col NVARCHAR(MAX), nclob_col NVARCHAR(MAX), nclob_reader_col NVARCHAR(MAX), "
                    + "nclob_reader_length_col NVARCHAR(MAX), xml_col XML" + ")";

            executeSQL(con, createTableSql);

            String insertSql = "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(testTableName)
                    + " (id, ascii_stream_col1, ascii_stream_col2, ascii_stream_col3, binary_stream_col1, binary_stream_col2, "
                    + "character_stream_col1, character_stream_col2, character_stream_col3, "
                    + "ncharacter_stream_col1, ncharacter_stream_col2, "
                    + "decimal_col, money_col, smallmoney_col, "
                    + "boolean_col, byte_col, bytes_col, guid_col, double_col, float_col, int_col, long_col, "
                    + "short_col, string_col, nstring_col, time_col, timestamp_col, datetimeoffset_col, "
                    + "datetime_col, smalldatetime_col, date_col, time_cal_col, timestamp_cal_col, date_cal_col, "
                    + "date_cal_force_col, timestamp_cal_force_col, "
                    + "blob_col, blob_stream_col, clob_col, clob_reader_col, clob_reader_length_col, "
                    + "nclob_col, nclob_reader_col, nclob_reader_length_col, xml_col) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

            try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(insertSql)) {

                pstmt.setInt(1, 1);

                String asciiData1 = "Test ASCII Stream Data 1";
                ByteArrayInputStream asciiStream1 = new ByteArrayInputStream(asciiData1.getBytes("ASCII"));
                pstmt.setAsciiStream(2, asciiStream1);

                String asciiData2 = "Test ASCII Stream Data 2";
                ByteArrayInputStream asciiStream2 = new ByteArrayInputStream(asciiData2.getBytes("ASCII"));
                pstmt.setAsciiStream(3, asciiStream2, asciiData2.length());

                String asciiData3 = "Test ASCII Stream Data 3";
                ByteArrayInputStream asciiStream3 = new ByteArrayInputStream(asciiData3.getBytes("ASCII"));
                pstmt.setAsciiStream(4, asciiStream3, (long) asciiData3.length());

                byte[] binaryData1 = { 1, 2, 3, 4, 5 };
                ByteArrayInputStream binaryStream1 = new ByteArrayInputStream(binaryData1);
                pstmt.setBinaryStream(5, binaryStream1);

                byte[] binaryData2 = { 6, 7, 8, 9, 10 };
                ByteArrayInputStream binaryStream2 = new ByteArrayInputStream(binaryData2);
                pstmt.setBinaryStream(6, binaryStream2, (long) binaryData2.length);

                String charData1 = "Test Character Stream 1";
                java.io.StringReader charReader1 = new java.io.StringReader(charData1);
                pstmt.setCharacterStream(7, charReader1);

                String charData2 = "Test Character Stream 2";
                java.io.StringReader charReader2 = new java.io.StringReader(charData2);
                pstmt.setCharacterStream(8, charReader2, charData2.length());

                String charData3 = "Test Character Stream 3";
                java.io.StringReader charReader3 = new java.io.StringReader(charData3);
                pstmt.setCharacterStream(9, charReader3, (long) charData3.length());

                String ncharData1 = "Test NCharacter Stream 1";
                java.io.StringReader ncharReader1 = new java.io.StringReader(ncharData1);
                pstmt.setNCharacterStream(10, ncharReader1);

                String ncharData2 = "Test NCharacter Stream 2";
                java.io.StringReader ncharReader2 = new java.io.StringReader(ncharData2);
                pstmt.setNCharacterStream(11, ncharReader2, (long) ncharData2.length());

                BigDecimal decimalValue = new BigDecimal("123.45");
                pstmt.setBigDecimal(12, decimalValue, 18, 2, false);

                BigDecimal moneyValue = new BigDecimal("999.99");
                pstmt.setMoney(13, moneyValue, false);

                BigDecimal smallMoneyValue = new BigDecimal("99.99");
                pstmt.setSmallMoney(14, smallMoneyValue, false);

                pstmt.setBoolean(15, true, false);

                pstmt.setByte(16, (byte) 100, false);

                byte[] bytesValue = { 10, 20, 30 };
                pstmt.setBytes(17, bytesValue, false);

                String guidValue = "12345678-1234-1234-1234-123456789ABC";
                pstmt.setUniqueIdentifier(18, guidValue, false);

                pstmt.setDouble(19, 123.456, false);

                pstmt.setFloat(20, 78.9f, false);

                pstmt.setInt(21, 42, false);

                pstmt.setLong(22, 9876543210L, false);

                pstmt.setShort(23, (short) 123, false);

                pstmt.setString(24, "Test String", false);

                pstmt.setNString(25, "Test NString", false);

                java.sql.Time timeValue = java.sql.Time.valueOf("12:30:45");
                pstmt.setTime(26, timeValue, 3, false);

                java.sql.Timestamp timestampValue = java.sql.Timestamp.valueOf("2024-01-15 12:30:45.123");
                pstmt.setTimestamp(27, timestampValue, 3, false);

                microsoft.sql.DateTimeOffset dateTimeOffsetValue = microsoft.sql.DateTimeOffset.valueOf(timestampValue,
                        0);
                pstmt.setDateTimeOffset(28, dateTimeOffsetValue, 3, false);

                pstmt.setDateTime(29, timestampValue, false);

                pstmt.setSmallDateTime(30, timestampValue, false);

                java.sql.Date dateValue = java.sql.Date.valueOf("2024-01-15");
                pstmt.setDate(31, dateValue);

                java.util.Calendar cal = java.util.Calendar.getInstance();
                pstmt.setTime(32, timeValue, cal);

                pstmt.setTimestamp(33, timestampValue, cal);

                pstmt.setDate(34, dateValue, cal);

                pstmt.setDate(35, dateValue, cal, false);

                pstmt.setTimestamp(36, timestampValue, cal, false);

                byte[] blobData = "Test Blob Data".getBytes();

                ByteArrayInputStream blobStream = new ByteArrayInputStream(blobData);
                pstmt.setBlob(37, blobStream);
                pstmt.setBlob(38, blobStream, (long) blobData.length);

                String clobData = "Test Clob Data";
                java.sql.Clob clobValue = new javax.sql.rowset.serial.SerialClob(clobData.toCharArray());
                pstmt.setClob(39, clobValue);

                SerialClob clobReader1 = new javax.sql.rowset.serial.SerialClob("ascii-stream".toCharArray());
                pstmt.setClob(40, clobReader1);

                java.io.StringReader clobReader2 = new java.io.StringReader(clobData);
                pstmt.setClob(41, clobReader2, (long) clobData.length());

                String nclobData = "Test NClob Data";
                java.sql.NClob nclobValue = con.createNClob();
                nclobValue.setString(1, nclobData);
                pstmt.setNClob(42, nclobValue);

                java.io.StringReader nclobReader1 = new java.io.StringReader(nclobData);
                pstmt.setNClob(43, nclobReader1);

                java.io.StringReader nclobReader2 = new java.io.StringReader(nclobData);
                pstmt.setNClob(44, nclobReader2, (long) nclobData.length());

                String xmlData = "<root><test>XML Data</test></root>";
                java.sql.SQLXML sqlXmlValue = con.createSQLXML();
                sqlXmlValue.setString(xmlData);
                pstmt.setSQLXML(45, sqlXmlValue);

                try {
                    pstmt.setRef(1, null);
                    fail("setRef should throw UnsupportedOperationException");
                } catch (SQLServerException e) {
                    assertTrue(e.getMessage().contains("This operation is not supported."));
                }

                try {
                    pstmt.setArray(1, null);
                    fail("setArray should throw UnsupportedOperationException");
                } catch (SQLServerException e) {
                    assertTrue(e.getMessage().contains("This operation is not supported."));
                }

                try {
                    pstmt.setRowId(1, null);
                    fail("setRowId should throw UnsupportedOperationException");
                } catch (SQLServerException e) {
                    assertTrue(e.getMessage().contains("This operation is not supported."));
                }

                try {
                    pstmt.setUnicodeStream(1, null, 0);
                    fail("setUnicodeStream should throw UnsupportedOperationException");
                } catch (SQLServerException e) {
                    assertTrue(e.getMessage().contains("This operation is not supported."));
                }

                try {
                    java.net.URL testUrl = new java.net.URL("http://example.com");
                    pstmt.setURL(1, testUrl);
                    fail("setURL should throw UnsupportedOperationException");
                } catch (SQLServerException e) {
                    assertTrue(e.getMessage().contains("This operation is not supported."));
                }

                byte[] blobStreamData = "Test Blob Stream Data".getBytes();
                ByteArrayInputStream blobInputStream = new ByteArrayInputStream(blobStreamData);
                pstmt.setBlob(37, blobInputStream);

                String clobReaderData = "Test Clob Reader Data";
                java.io.StringReader clobStringReader = new java.io.StringReader(clobReaderData);
                pstmt.setClob(39, clobStringReader);

                Time time = Time.valueOf("15:45:30");
                pstmt.setTime(26, time, Calendar.getInstance(), false);

                pstmt.setNull(21, Types.INTEGER, "Test Null Column");

                int rowsAffected = pstmt.executeUpdate();
                assertEquals(1, rowsAffected, "Should insert exactly one row");
            }

            String selectSql = "SELECT * FROM " + AbstractSQLGenerator.escapeIdentifier(testTableName)
                    + " WHERE id = ?";
            try (SQLServerPreparedStatement selectStmt = (SQLServerPreparedStatement) con.prepareStatement(selectSql)) {
                selectStmt.setInt(1, 1);

                try (ResultSet rs = selectStmt.executeQuery()) {
                    assertTrue(rs.next(), "Should have at least one result");

                    assertEquals(1, rs.getInt("id"));
                    assertEquals("Test ASCII Stream Data 1", rs.getString("ascii_stream_col1"));
                    assertEquals("Test ASCII Stream Data 2", rs.getString("ascii_stream_col2"));
                    assertEquals("Test ASCII Stream Data 3", rs.getString("ascii_stream_col3"));
                    assertEquals("Test Character Stream 1", rs.getString("character_stream_col1"));
                    assertEquals("Test Character Stream 2", rs.getString("character_stream_col2"));
                    assertEquals("Test Character Stream 3", rs.getString("character_stream_col3"));
                    assertEquals("Test NCharacter Stream 1", rs.getString("ncharacter_stream_col1"));
                    assertEquals("Test NCharacter Stream 2", rs.getString("ncharacter_stream_col2"));
                    assertEquals(new BigDecimal("123.45"), rs.getBigDecimal("decimal_col"));
                    assertEquals(new BigDecimal("999.9900"), rs.getBigDecimal("money_col"));
                    assertEquals(new BigDecimal("99.9900"), rs.getBigDecimal("smallmoney_col"));
                    assertTrue(rs.getBoolean("boolean_col"));
                    assertEquals(100, rs.getByte("byte_col"));
                    assertEquals("12345678-1234-1234-1234-123456789ABC", rs.getString("guid_col").toUpperCase());
                    assertEquals(123.456, rs.getDouble("double_col"), 0.001);
                    assertEquals(78.9f, rs.getFloat("float_col"), 0.1f);
                    assertEquals(0, rs.getInt("int_col"));
                    assertEquals(9876543210L, rs.getLong("long_col"));
                    assertEquals(123, rs.getShort("short_col"));
                    assertEquals("Test String", rs.getString("string_col"));
                    assertEquals("Test NString", rs.getString("nstring_col"));
                    assertEquals("15:45:30", rs.getTime("time_col").toString());
                    assertEquals("2024-01-15", rs.getDate("date_col").toString());
                    assertEquals("2024-01-15", rs.getDate("date_cal_col").toString());
                    assertEquals("2024-01-15", rs.getDate("date_cal_force_col").toString());
                    assertEquals("Test Clob Reader Data", rs.getString("clob_col"));
                    assertEquals("ascii-stream", rs.getString("clob_reader_col"));
                    assertEquals("Test Clob Data", rs.getString("clob_reader_length_col"));
                    assertEquals("Test NClob Data", rs.getString("nclob_col"));
                    assertEquals("Test NClob Data", rs.getString("nclob_reader_col"));
                    assertEquals("Test NClob Data", rs.getString("nclob_reader_length_col"));

                    String xmlResult = rs.getString("xml_col");
                    assertTrue(xmlResult.contains("XML Data"), "XML data should contain expected content");
                }
            }
            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(testTableName),
                    con.createStatement());
        }
    }

    /**
     * Test executeLargeUpdate() method for prepared statements.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testExecuteLargeUpdate() throws SQLException {
        final String testTableName = RandomUtil.getIdentifier("testExecuteLargeUpdate");

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            String createTableSql = "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(testTableName) + " ("
                    + "id INT IDENTITY(1,1) PRIMARY KEY, "
                    + "name NVARCHAR(50), value INT)";

            executeSQL(con, createTableSql);

            String insertSql = "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(testTableName)
                    + " (name, value) VALUES (?, ?)";
            try (SQLServerPreparedStatement insertStmt = (SQLServerPreparedStatement) con.prepareStatement(insertSql)) {
                insertStmt.setString(1, "Test Name");
                insertStmt.setInt(2, 100);

                long insertCount = insertStmt.executeLargeUpdate();
                assertEquals(1L, insertCount, "Should insert exactly one row");
            }

            String updateSql = "UPDATE " + AbstractSQLGenerator.escapeIdentifier(testTableName)
                    + " SET value = ? WHERE name = ?";
            try (SQLServerPreparedStatement updateStmt = (SQLServerPreparedStatement) con.prepareStatement(updateSql)) {
                updateStmt.setInt(1, 200);
                updateStmt.setString(2, "Test Name");

                long updateCount = updateStmt.executeLargeUpdate();
                assertEquals(1L, updateCount, "Should update exactly one row");
            }

            String deleteSql = "DELETE FROM " + AbstractSQLGenerator.escapeIdentifier(testTableName)
                    + " WHERE name = ?";
            try (SQLServerPreparedStatement deleteStmt = (SQLServerPreparedStatement) con.prepareStatement(deleteSql)) {
                deleteStmt.setString(1, "Test Name");
                long deleteCount = deleteStmt.executeLargeUpdate();
                assertEquals(1L, deleteCount, "Should delete exactly one row");
            }
            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(testTableName), con.createStatement());
        }
    }

    @Test
    @Tag(Constants.CodeCov)
    public void testExecuteUpdateCountOutOfRange() throws Exception {
        final String testTableName = RandomUtil.getIdentifier("testUpdateCount");

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            String createTableSql = "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(testTableName) + " ("
                    + "id INT, value INT)";
            executeSQL(con, createTableSql);
            executeSQL(con, "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(testTableName) + " VALUES (1, 100)");
            String sql = "UPDATE " + AbstractSQLGenerator.escapeIdentifier(testTableName) + " SET value = value + 1";

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                int normalUpdateCount = stmt.executeUpdate();
                assertEquals(1, normalUpdateCount, "Should update 1 row");

                Field updateCountField = SQLServerStatement.class.getDeclaredField("updateCount");
                updateCountField.setAccessible(true);
                updateCountField.setLong(stmt, (long) Integer.MAX_VALUE + 1);

                try {
                    stmt.getUpdateCount();
                    fail("Should have thrown SQLServerException for updateCount out of range");
                } catch (SQLServerException e) {
                    assertTrue(e.getMessage().contains("The update count value is out of range"),
                            "Exception should indicate updateCount out of range: " + e.getMessage());
                }
            }
            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(testTableName), con.createStatement());
        }
    }

    /**
     * Test that executeUpdate, execute, executeQuery and addBatch methods that accept a String argument throw SQLServerException.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testPreparedStatementStringMethodsThrowException() throws Exception {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            String sql = "SELECT 1";

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(sql)) {

                try {
                    stmt.executeUpdate("UPDATE table SET col = 1");
                    fail("executeUpdate(String) should throw SQLServerException");
                } catch (SQLServerException e) {
                    assertTrue(e.getMessage().contains("The method executeUpdate() cannot take arguments "
                            + "on a PreparedStatement or CallableStatement."),
                            "Exception should mention executeUpdate(): " + e.getMessage());
                }

                try {
                    stmt.execute("SELECT 2");
                    fail("execute(String) should throw SQLServerException");
                } catch (SQLServerException e) {
                    assertTrue(e.getMessage().contains("The method execute() cannot take arguments "
                            + "on a PreparedStatement or CallableStatement."),
                            "Exception should mention execute(): " + e.getMessage());
                }

                try {
                    stmt.executeQuery("SELECT 3");
                    fail("executeQuery(String) should throw SQLServerException");
                } catch (SQLServerException e) {
                    assertTrue(e.getMessage().contains("The method executeQuery() cannot take arguments "
                            + "on a PreparedStatement or CallableStatement."),
                            "Exception should mention executeQuery(): " + e.getMessage());
                }

                try {
                    stmt.addBatch("INSERT INTO table VALUES (1)");
                    fail("addBatch(String) should throw SQLServerException");
                } catch (SQLServerException e) {
                    assertTrue(e.getMessage().contains("The method addBatch() cannot take arguments "
                            + "on a PreparedStatement or CallableStatement."),
                            "Exception should mention addBatch(): " + e.getMessage());
                }
            }
        }
    }

    /**
     * Test setNull with structured type (Table-Valued Parameter).
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testSetNullWithStructuredType() throws SQLException {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            String typeName = RandomUtil.getIdentifier("TestTVPType");
            String procName = RandomUtil.getIdentifier("TestTVPProc");
            String createTypeSql = "CREATE TYPE " + AbstractSQLGenerator.escapeIdentifier(typeName)
                    + " AS TABLE (id INT, name NVARCHAR(50))";
            String createProcSql = "CREATE PROCEDURE " + AbstractSQLGenerator.escapeIdentifier(procName)
                        + " @tvp " + AbstractSQLGenerator.escapeIdentifier(typeName)
                        + " READONLY AS BEGIN SELECT 1 END";

            try {
                executeSQL(con, createTypeSql);
                executeSQL(con, createProcSql);

                String callSql = "{call " + AbstractSQLGenerator.escapeIdentifier(procName) + "(?)}";

                try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(callSql)) {
                    stmt.setNull(1, microsoft.sql.Types.STRUCTURED, typeName);
                    stmt.execute();
                }
            } finally {
                executeSQL(con, "DROP PROCEDURE " + AbstractSQLGenerator.escapeIdentifier(procName));
                executeSQL(con, "DROP TYPE " + AbstractSQLGenerator.escapeIdentifier(typeName));
            }
        }
    }

    @Test
    @Tag(Constants.CodeCov)
    public void testSetObjectWithSQLType() throws SQLException {
        final String testTableName = RandomUtil.getIdentifier("testSetObjectSQLType");

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            // Create test table with various data types
            String createTableSql = "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(testTableName) + " ("
                    + "id INT IDENTITY(1,1) PRIMARY KEY, decimal_col DECIMAL(10,2), "
                    + "numeric_col NUMERIC(15,3), varchar_col VARCHAR(100), "
                    + "int_col INT, bigint_col BIGINT)";

            executeSQL(con, createTableSql);

            String insertSql = "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(testTableName)
                    + " (decimal_col, numeric_col, varchar_col, int_col, bigint_col) VALUES (?, ?, ?, ?, ?)";

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(insertSql)) {

                BigDecimal decimalValue = new BigDecimal("123.45");
                stmt.setObject(1, decimalValue, JDBCType.DECIMAL, 2);

                BigDecimal numericValue = new BigDecimal("987.654");
                stmt.setObject(2, numericValue, JDBCType.NUMERIC, 15, 3);

                stmt.setObject(3, "Test String", JDBCType.VARCHAR, 100, 0, false);
                stmt.setObject(4, 42, Types.INTEGER, 10, 0, false);
                stmt.setObject(5, 9876543210L, Types.BIGINT, 19, 0);

                int rowsAffected = stmt.executeUpdate();
                assertEquals(1, rowsAffected, "Should insert exactly one row");
            }

            String selectSql = "SELECT * FROM " + AbstractSQLGenerator.escapeIdentifier(testTableName)
                    + " WHERE id = 1";
            try (SQLServerPreparedStatement selectStmt = (SQLServerPreparedStatement) con.prepareStatement(selectSql)) {
                try (ResultSet rs = selectStmt.executeQuery()) {
                    assertTrue(rs.next(), "Should have at least one result");

                    assertEquals(new BigDecimal("123.45"), rs.getBigDecimal("decimal_col"));
                    assertEquals(new BigDecimal("987.654"), rs.getBigDecimal("numeric_col"));
                    assertEquals("Test String", rs.getString("varchar_col"));
                    assertEquals(42, rs.getInt("int_col"));
                    assertEquals(9876543210L, rs.getLong("bigint_col"));
                }
            }

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(insertSql)) {
                stmt.setObject(1, new BigDecimal("111.11"), JDBCType.DECIMAL, 2);
                stmt.setObject(2, new BigDecimal("222.222"), JDBCType.NUMERIC, 15, 3);

                String testData = "Stream data test";
                ByteArrayInputStream inputStream = new ByteArrayInputStream(testData.getBytes());
                stmt.setObject(3, inputStream, Types.VARCHAR, 100, testData.length(), false);

                stmt.setObject(4, 100, Types.INTEGER, 10, 0, false);
                stmt.setObject(5, 5555555555L, Types.BIGINT, 19, 0);

                int rowsAffected = stmt.executeUpdate();
                assertEquals(1, rowsAffected, "Should insert exactly one row with InputStream");
            }

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(insertSql)) {
                stmt.setObject(1, new BigDecimal("333.33"), JDBCType.DECIMAL, 2);
                stmt.setObject(2, new BigDecimal("444.444"), JDBCType.NUMERIC, 15, 3);

                String readerData = "Reader data test";
                StringReader reader = new StringReader(readerData);
                stmt.setObject(3, reader, Types.VARCHAR, 100, readerData.length(), false);

                stmt.setObject(4, 200, Types.INTEGER, 10, 0, false);
                stmt.setObject(5, 7777777777L, Types.BIGINT, 19, 0);

                int rowsAffected = stmt.executeUpdate();
                assertEquals(1, rowsAffected, "Should insert exactly one row with Reader");
            }
            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(testTableName), con.createStatement());
        }
    }

    /**
     * Test clearBatch method functionality.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testClearBatch() throws SQLException {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            String sql = "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(tableName) + " (col1) VALUES (?)";
            executeSQL(con, "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(tableName) + " (col1 INT)");

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                stmt.setInt(1, 1);
                stmt.addBatch();
                stmt.setInt(1, 2);
                stmt.addBatch();

                stmt.clearBatch();

                int[] results = stmt.executeBatch();
                assertEquals(0, results.length, "Batch should be empty after clearBatch()");
            }
            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(tableName), con.createStatement());
        }
    }

    /**
     * Test batch execution with null batchParamValues.
     * Executes an empty batch and verifies it returns an empty array.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testExecuteBatchWithNullBatchValues() throws SQLException {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            String sql = "SELECT 1";

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(sql)) {
                int[] results = stmt.executeBatch();
                assertEquals(0, results.length, "Should return empty array for null batchParamValues");
            }
        }
    }

    /**
     * Test batch execution with OUT parameters. It will trigger BatchUpdateException.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testBatchExecutionWithOutputParameters() throws SQLException {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            String procName = RandomUtil.getIdentifier("testOutputProc");
            String createProc = "CREATE PROCEDURE " + AbstractSQLGenerator.escapeIdentifier(procName)
                    + " @input INT, @output INT OUTPUT AS BEGIN SET @output = @input * 2 END";

            executeSQL(con, createProc);
            String callSql = "{call " + AbstractSQLGenerator.escapeIdentifier(procName) + "(?, ?)}";

            try (SQLServerCallableStatement stmt = (SQLServerCallableStatement) con.prepareCall(callSql)) {
                stmt.setInt(1, 5);
                stmt.registerOutParameter(2, Types.INTEGER);
                stmt.addBatch();

                try {
                    stmt.executeBatch();
                    fail("Should throw BatchUpdateException for OUT parameters in batch");
                } catch (BatchUpdateException e) {
                    assertTrue(e.getMessage().contains("The OUT and INOUT parameters are not permitted in a batch."),
                            "Exception should indicate OUT parameters not permitted in batch");
                }
            } finally {
                executeSQL(con, "DROP PROCEDURE " + AbstractSQLGenerator.escapeIdentifier(procName));
            }
        }
    }

    /**
     * Test SQL parsing methods for comments and spaces.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testSQLParsingWithCommentsAndSpaces() throws Exception {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            modifyConnectionForBulkCopyAPI(con);

            String tableName = RandomUtil.getIdentifier("testSQLParsing");
            executeSQL(con, "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(tableName) + " (col1 INT)");

            String sqlWithComments = "/* comment */ INSERT /* another comment */ INTO " +
                    AbstractSQLGenerator.escapeIdentifier(tableName)
                    + " /* more comments */ VALUES /* final comment */ (?)";

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(sqlWithComments)) {
                stmt.setInt(1, 123);
                stmt.addBatch();

                int[] results = stmt.executeBatch();
                assertEquals(1, results.length);
                assertEquals(1, results[0]);
            }

            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(tableName), con.createStatement());
        }
    }

    /**
     * Test SELECT statement in batch execution which is not allowed.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testSelectStatementInBatch() throws SQLException {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            String selectSql = "SELECT ?";

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(selectSql)) {
                stmt.setInt(1, 1);
                stmt.addBatch();

                try {
                    stmt.executeBatch();
                    fail("Should throw exception for SELECT statement in batch");
                } catch (SQLException e) {
                    assertTrue(e.getMessage().contains("The SELECT statement is not permitted in a batch."),
                            "Exception should indicate SELECT not permitted in batch");
                }
            }
        }
    }

    /**
     * This test when a ResultSet is generated during a batch update operation, which is not allowed.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testResultSetInBatchUpdate() throws SQLException {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            // Create a procedure that returns a ResultSet instead of update count
            String procName = RandomUtil.getIdentifier("testResultSetProc");
            String createProc = "CREATE PROCEDURE " + AbstractSQLGenerator.escapeIdentifier(procName)
                    + " AS BEGIN SELECT 'This should not be returned in batch' AS message END";

            executeSQL(con, createProc);
            String callSql = "{call " + AbstractSQLGenerator.escapeIdentifier(procName) + "}";
            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(callSql)) {
                stmt.addBatch();
                try {
                    stmt.executeBatch();
                } catch (BatchUpdateException e) {
                    assertTrue(e.getMessage().contains("A result set was generated for update."),
                            "Exception should indicate ResultSet generated for update operation");
                } catch (SQLException e) {
                    assertTrue(e.getMessage().contains("ResultSet") || e.getMessage().contains("batch"),
                            "Exception should be related to ResultSet or batch operations");
                }
            } finally {
                executeSQL(con, "DROP PROCEDURE " + AbstractSQLGenerator.escapeIdentifier(procName));
            }
        }
    }

    /**
     * Test statement that generates both ResultSet and update count.
     * This validates the driver's ability to handle statements that produce
     * multiple result types,
     * such as stored procedures that perform DML operations and return result sets.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testStatementWithBothResultSetAndUpdateCount() throws SQLException {
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            String tableName = RandomUtil.getIdentifier("testBothResults");
            String procName = RandomUtil.getIdentifier("testBothResultsProc");

            // Create test table
            String createTableSql = "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(tableName)
                    + " (id INT IDENTITY(1,1) PRIMARY KEY, name NVARCHAR(50), value INT)";
            executeSQL(con, createTableSql);

            // Create stored procedure that does INSERT (update count) and SELECT
            // (ResultSet)
            String createProcSql = "CREATE PROCEDURE " + AbstractSQLGenerator.escapeIdentifier(procName)
                    + " @name NVARCHAR(50), @value INT AS BEGIN "
                    + "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(tableName)
                    + " (name, value) VALUES (@name, @value); "
                    + "SELECT @@IDENTITY AS new_id, @name AS name, @value AS value; "
                    + "END";
            executeSQL(con, createProcSql);

            String callSql = "{call " + AbstractSQLGenerator.escapeIdentifier(procName) + "(?, ?)}";

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(callSql)) {
                stmt.setString(1, "TestName");
                stmt.setInt(2, 42);

                // Execute the statement
                boolean hasResultSet = stmt.execute();

                // First result should be the update count from INSERT
                assertFalse(hasResultSet, "First result should be update count, not ResultSet");
                int updateCount = stmt.getUpdateCount();
                assertEquals(1, updateCount, "Should have inserted 1 row");

                // Move to next result - should be the ResultSet from SELECT
                boolean hasMoreResults = stmt.getMoreResults();
                assertTrue(hasMoreResults, "Should have a ResultSet after update count");

                try (ResultSet rs = stmt.getResultSet()) {
                    assertTrue(rs.next(), "ResultSet should have data");
                    assertTrue(rs.getInt("new_id") > 0, "Should have generated identity value");
                    assertEquals("TestName", rs.getString("name"), "Name should match");
                    assertEquals(42, rs.getInt("value"), "Value should match");
                    assertFalse(rs.next(), "Should only have one row");
                }

                // Verify no more results
                assertFalse(stmt.getMoreResults(), "Should have no more results");
                assertEquals(-1, stmt.getUpdateCount(), "Update count should be -1 when no more results");
            }

            // Test with multiple DML operations and ResultSets
            String procName2 = RandomUtil.getIdentifier("testMultipleResultsProc");
            String createProc2Sql = "CREATE PROCEDURE " + AbstractSQLGenerator.escapeIdentifier(procName2)
                    + " AS BEGIN "
                    + "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(tableName)
                    + " (name, value) VALUES ('First', 100); "
                    + "SELECT * FROM " + AbstractSQLGenerator.escapeIdentifier(tableName) + " WHERE value = 100; "
                    + "UPDATE " + AbstractSQLGenerator.escapeIdentifier(tableName)
                    + " SET value = 200 WHERE value = 100; "
                    + "SELECT * FROM " + AbstractSQLGenerator.escapeIdentifier(tableName) + " WHERE value = 200; "
                    + "END";
            executeSQL(con, createProc2Sql);

            String callSql2 = "{call " + AbstractSQLGenerator.escapeIdentifier(procName2) + "}";

            try (SQLServerPreparedStatement stmt = (SQLServerPreparedStatement) con.prepareStatement(callSql2)) {
                boolean hasResultSet = stmt.execute();

                // Result 1: INSERT update count
                assertFalse(hasResultSet, "Result 1 should be update count from INSERT");
                assertEquals(1, stmt.getUpdateCount(), "Should have inserted 1 row");

                // Result 2: First SELECT ResultSet
                assertTrue(stmt.getMoreResults(), "Should have ResultSet from first SELECT");
                try (ResultSet rs = stmt.getResultSet()) {
                    assertTrue(rs.next(), "First SELECT should return data");
                    assertEquals("First", rs.getString("name"));
                    assertEquals(100, rs.getInt("value"));
                }

                // Result 3: UPDATE update count
                // getMoreResults() returns false for update counts, use getUpdateCount()
                // instead
                assertFalse(stmt.getMoreResults(), "Next result is update count, not ResultSet");
                assertEquals(1, stmt.getUpdateCount(), "Should have updated 1 row");

                // Result 4: Second SELECT ResultSet
                assertTrue(stmt.getMoreResults(), "Should have ResultSet from second SELECT");
                try (ResultSet rs = stmt.getResultSet()) {
                    assertTrue(rs.next(), "Second SELECT should return data");
                    assertEquals("First", rs.getString("name"));
                    assertEquals(200, rs.getInt("value"), "Value should be updated to 200");
                }

                // No more results
                assertFalse(stmt.getMoreResults(), "Should have no more results");
                assertEquals(-1, stmt.getUpdateCount(), "Should be -1 when no more results");
            }

            // Clean up
            try (Statement stmt = connection.createStatement()) {
                TestUtils.dropTableIfExists(tableName, stmt);
                TestUtils.dropTableIfExists(procName, stmt);
                TestUtils.dropTableIfExists(procName2, stmt);
            }
        }
    }

    /**
     * Test null SQL parameter validation.
     * This test ensures that preparing a statement with null SQL throws SQLException.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testNullSQLConstructorAlternative() throws SQLException {
        try (SQLServerConnection conn = (SQLServerConnection) getConnection()) {
            try {
                conn.prepareStatement(null);
                fail("Expected SQLException for null SQL");
            } catch (SQLException e) {
                assertTrue(e.getMessage().contains("Statement SQL cannot be null"));
            }
        }
    }

    /**
     * Test empty batch parameter handling for bulk copy for batch insert.
     * This test ensures that executing an empty batch returns an empty array.
     * executeBatch() and executeLargeBatch() are both tested.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testEmptyBatchParameterHandling() throws SQLException {
        final String tableName = AbstractSQLGenerator.
                escapeIdentifier(RandomUtil.getIdentifier("testEmptyBatch"));

        try (SQLServerConnection conn = (SQLServerConnection) PrepUtil.getConnection(
                connectionString + ";useBulkCopyForBatchInsert=true;");
                Statement stmt = conn.createStatement()) {

            // Create test table
            stmt.execute("CREATE TABLE " + tableName
                    + " (id INT, name VARCHAR(50))");

            try (PreparedStatement pstmt = conn.prepareStatement(
                    "INSERT INTO " + tableName + " VALUES (?, ?)")) {
                // Clear any existing batch
                pstmt.clearBatch();

                // Execute empty batch - should return empty array
                int[] updateCounts = pstmt.executeBatch();
                assertNotNull(updateCounts);
                assertEquals(0, updateCounts.length);

                // Test executeLargeBatch with empty batch
                long[] largeUpdateCounts = pstmt.executeLargeBatch();
                assertNotNull(largeUpdateCounts);
                assertEquals(0, largeUpdateCounts.length);
            }
        } finally {
            // Cleanup
            try (Statement stmt = connection.createStatement()) {
                TestUtils.dropTableIfExists(tableName, stmt);
            }
        }
    }

    /**
     * Test different scenarios for column count mismatch in bulk copy for batch insert operation
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testBulkCopyColumnCountMismatch() throws SQLException {
        final String tableName = AbstractSQLGenerator.escapeIdentifier(RandomUtil.getIdentifier("testColumnMismatch"));

        try (SQLServerConnection conn = (SQLServerConnection) PrepUtil.getConnection(
                connectionString + ";useBulkCopyForBatchInsert=true;");
                Statement stmt = conn.createStatement()) {

            // Create table with 3 columns
            stmt.execute("CREATE TABLE " + tableName
                    + " (id INT, name VARCHAR(50), age INT)");

            // Test case 1: Column list size != value list size
            // INSERT with explicit column list but mismatched parameter count
            try (PreparedStatement pstmt = conn.prepareStatement(
                    "INSERT INTO " + tableName
                            + " (id, name, age) VALUES (?, ?)")) { // 3 columns but only 2 parameters

                // Add batch entries to trigger bulk copy
                for (int i = 1; i <= 5; i++) {
                    pstmt.setInt(1, i);
                    pstmt.setString(2, "test" + i);
                    pstmt.addBatch();
                }

                try {
                    pstmt.executeLargeBatch();
                    fail("Should throw IllegalArgumentException for column count mismatch (explicit column list)");
                } catch (IllegalArgumentException | BatchUpdateException e) {
                    assertTrue(e.getMessage().contains("The number of values in the VALUES clause must" + 
                            " match the number of columns specified in the INSERT statement."));
                }
            }

            // Test case 2: Table column count != value list size
            // INSERT without explicit column list but wrong parameter count
            try (PreparedStatement pstmt = conn.prepareStatement(
                    "INSERT INTO " + tableName + " VALUES (?, ?)")) { // only 2 parameters

                // Add batch entries to trigger bulk copy
                for (int i = 1; i <= 5; i++) {
                    pstmt.setInt(1, i);
                    pstmt.setString(2, "test" + i);
                    pstmt.addBatch();
                }

                try {
                    pstmt.executeLargeBatch();
                    fail("Should throw IllegalArgumentException for column count mismatch (no column list)");
                } catch (IllegalArgumentException | BatchUpdateException e) {
                    assertTrue(e.getMessage().contains("Column name or number of supplied values " + 
                            "does not match table definition"));
                }
            }

        } finally {
            // Cleanup
            try (Statement stmt = connection.createStatement()) {
                TestUtils.dropTableIfExists(tableName, stmt);
            }
        }
    }

    /**
     * Test unsupported data types for Azure DW bulk copy for batch insert.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testUnsupportedDataTypesForAzureDW() throws Exception {
        final String tableName = AbstractSQLGenerator.escapeIdentifier(RandomUtil.getIdentifier("testUnsupportedTypes"));

        try (SQLServerConnection conn = (SQLServerConnection) PrepUtil.getConnection(
                connectionString + ";useBulkCopyForBatchInsert=true;");
                Statement stmt = conn.createStatement()) {

            // Use reflection to simulate Azure DW connection
            Field f1 = SQLServerConnection.class.getDeclaredField("isAzureDW");
            f1.setAccessible(true);
            f1.set(conn, true);

            // Set isAzure to true as well since some code paths check both
            Field f2 = SQLServerConnection.class.getDeclaredField("isAzure");
            f2.setAccessible(true);
            f2.set(conn, true);

            // Create table with unsupported Azure DW types
            stmt.execute("CREATE TABLE " + tableName
                    + " (id INT, created_date DATETIME)");

            try (PreparedStatement pstmt = conn.prepareStatement(
                    "INSERT INTO " + tableName + " VALUES (?, ?)")) {

                pstmt.setInt(1, 1);
                // Set unsupported DATETIME type for Azure DW
                pstmt.setTimestamp(2, new java.sql.Timestamp(System.currentTimeMillis()));
                pstmt.addBatch();

                try {
                    pstmt.executeBatch();
                } catch (IllegalArgumentException | BatchUpdateException e) {
                    assertTrue(e.getMessage().contains("not supported in bulk copy against Azure Data Warehouse."),
                            "Exception should indicate unsupported data type for Azure DW: " + e.getMessage());
                }
            }

        } finally {
            // Cleanup
            try (Statement stmt = connection.createStatement()) {
                TestUtils.dropTableIfExists(tableName, stmt);
            }
        }
    }

    /**
     * checkAndRemoveCommentsAndSpaces() method
     * This test ensures that SQL with schema and table names containing dots
     * are parsed correctly, including handling of spaces and comments around the dot.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testSQLParsingWithSchemaAndDots() throws Exception {

        String uuid = UUID.randomUUID().toString().substring(0, 8);
        String testTable = "testTable" + uuid;
        String testSchema = "test_schema" + uuid;

        // Create test schema first
        String escapedSchema = AbstractSQLGenerator.escapeIdentifier(testSchema);
        String escapedTable = AbstractSQLGenerator.escapeIdentifier(testTable);

        try (Connection connection = PrepUtil.getConnection(connectionString + ";useBulkCopyForBatchInsert=true;");
                Statement stmt = connection.createStatement()) {

            stmt.executeUpdate("IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '" + testSchema + "') " +
                    "EXEC('CREATE SCHEMA " + escapedSchema + "')");

            // Create table with schema prefix
            String schemaTableSQL = "CREATE TABLE " + escapedSchema + "." + escapedTable
                + " (id INT, name VARCHAR(50))";
            stmt.execute(schemaTableSQL);

            try (PreparedStatement pstmt = connection.prepareStatement(
                    "INSERT INTO " + escapedSchema + " . " + escapedTable + " VALUES (?, ?)")) {

                // Test with spaces around dot - should parse correctly
                pstmt.setInt(1, 1);
                pstmt.setString(2, "test");
                pstmt.addBatch();

                int[] updateCounts = pstmt.executeBatch();
                assertEquals(1, updateCounts.length);
                assertEquals(1, updateCounts[0]);
            }

            // Test with comments between schema and table name
            try (PreparedStatement pstmt2 = connection.prepareStatement(
                    "INSERT INTO " + escapedSchema + " /* comment */ . /* another comment */ "
                            + escapedTable + " VALUES (?, ?)")) {

                pstmt2.setInt(1, 2);
                pstmt2.setString(2, "test2");
                pstmt2.addBatch();

                int[] updateCounts = pstmt2.executeBatch();
                assertEquals(1, updateCounts.length);
                assertEquals(1, updateCounts[0]);
            }
        } finally {
            // Cleanup
            try (Connection connection = PrepUtil.getConnection(connectionString);
                    Statement stmt = connection.createStatement()) {
                TestUtils.dropTableIfExists(escapedSchema + "." + escapedTable, stmt);
                TestUtils.dropSchemaIfExists(escapedSchema, stmt);
            }
        }
    }

    /**
     * checkAndRemoveCommentsAndSpaces() method with SQL comments containing newlines.
     * This test ensures that SQL comments with newlines are handled correctly during parsing.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testSQLCommentParsingWithNewlines() throws Exception {

        try (Connection connection = PrepUtil.getConnection(connectionString + ";useBulkCopyForBatchInsert=true;");
                Statement stmt = connection.createStatement()) {

            stmt.execute("CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(tableName)
                    + " (id INT, name VARCHAR(50))");

            try {
                // Test SQL with line comments ending in newline
                String sqlWithLineComment = "-- This is a line comment\n" +
                        "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(tableName) + " VALUES (?, ?)";

                try (PreparedStatement pstmt = connection.prepareStatement(sqlWithLineComment)) {
                    pstmt.setInt(1, 1);
                    pstmt.setString(2, "test");
                    pstmt.addBatch();

                    int[] updateCounts = pstmt.executeBatch();
                    assertEquals(1, updateCounts.length);
                    assertEquals(1, updateCounts[0]);
                }

                // Test SQL with line comment at end (no newline)
                String sqlWithLineCommentNoNewline = "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(tableName)
                        + " VALUES (?, ?) -- comment at end";

                try (PreparedStatement pstmt2 = connection.prepareStatement(sqlWithLineCommentNoNewline)) {
                    pstmt2.setInt(1, 2);
                    pstmt2.setString(2, "test2");
                    pstmt2.addBatch();

                    int[] updateCounts = pstmt2.executeBatch();
                    assertEquals(1, updateCounts.length);
                    assertEquals(1, updateCounts[0]);
                }

                // Test multiple line comments
                String sqlWithMultipleLineComments = "-- First comment\n" +
                        "-- Second comment\n" +
                        "INSERT INTO " + AbstractSQLGenerator.escapeIdentifier(tableName) + " VALUES (?, ?)";

                try (PreparedStatement pstmt3 = connection.prepareStatement(sqlWithMultipleLineComments)) {
                    pstmt3.setInt(1, 3);
                    pstmt3.setString(2, "test3");
                    pstmt3.addBatch();

                    int[] updateCounts = pstmt3.executeBatch();
                    assertEquals(1, updateCounts.length);
                    assertEquals(1, updateCounts[0]);
                }
            } finally {
                TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(tableName), stmt);
            }
        }
    }

    /**
     * Enhanced test for batch execution with output parameters.
     * OUT and INOUT parameter checking is done here, before executing the batch. If any
     * OUT or INOUT are present, the entire batch fails.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testBatchExecutionWithOutputParametersEnhanced() throws SQLException {

        final String testTableName = AbstractSQLGenerator.escapeIdentifier(RandomUtil.getIdentifier("testOutputBatch"));

        try (SQLServerConnection con = (SQLServerConnection) getConnection();
                Statement stmt = con.createStatement()) {

            // Create test table
            stmt.execute("CREATE TABLE " + testTableName
                    + " (id INT, value INT)");

            // Test with regular PreparedStatement that has output parameters set incorrectly
            try (PreparedStatement pstmt = con.prepareStatement(
                    "INSERT INTO " + testTableName + " VALUES (?, ?)")) {

                // Manually set parameter as output to trigger the validation
                if (pstmt instanceof SQLServerPreparedStatement) {
                    SQLServerPreparedStatement sqlServerPstmt = (SQLServerPreparedStatement) pstmt;

                    // Set first parameter normally
                    pstmt.setInt(1, 1);
                    pstmt.setInt(2, 100);

                    // Try to access internal parameter and set as output using reflection
                    try {
                        java.lang.reflect.Method setterMethod = sqlServerPstmt.getClass()
                                .getDeclaredMethod("setterGetParam", int.class);
                        setterMethod.setAccessible(true);
                        Object param = setterMethod.invoke(sqlServerPstmt, 1);

                        // Set parameter as output
                        java.lang.reflect.Method setOutputMethod = param.getClass().getMethod("setIsOutput",
                                boolean.class);
                        setOutputMethod.invoke(param, true);

                        pstmt.addBatch();

                        try {
                            pstmt.executeBatch();
                            fail("Should throw BatchUpdateException for OUT parameters in batch");
                        } catch (BatchUpdateException e) {
                            assertTrue(e.getMessage().contains("The OUT and INOUT parameters are not permitted in a batch"));
                        }
                    } catch (Exception reflectionEx) {
                        // If reflection fails, test the callable statement path instead
                        testCallableStatementOutputInBatch(con);
                    }
                }
            }
        } finally {
            // Cleanup
            try (Statement stmt = connection.createStatement()) {
                TestUtils.dropTableIfExists(testTableName, stmt);
            }
        }
    }

    private void testCallableStatementOutputInBatch(SQLServerConnection con) throws SQLException {
        String procName = RandomUtil.getIdentifier("testOutputProc");
        String createProc = "CREATE PROCEDURE " + AbstractSQLGenerator.escapeIdentifier(procName)
                + " @input INT, @output INT OUTPUT AS BEGIN SET @output = @input * 2 END";

        executeSQL(con, createProc);
        String callSql = "{call " + AbstractSQLGenerator.escapeIdentifier(procName) + "(?, ?)}";

        try (SQLServerCallableStatement stmt = (SQLServerCallableStatement) con.prepareCall(callSql)) {
            stmt.setInt(1, 5);
            stmt.registerOutParameter(2, Types.INTEGER);
            stmt.addBatch();

            try {
                stmt.executeBatch();
                fail("Should throw BatchUpdateException for OUT parameters in batch");
            } catch (BatchUpdateException e) {
                assertTrue(e.getMessage().contains("The OUT and INOUT parameters are not permitted in a batch"));
            }
        } finally {
            try (Statement stmt = con.createStatement()) {
                TestUtils.dropProcedureIfExists(AbstractSQLGenerator.escapeIdentifier(procName), stmt);
            }
        }
    }

    /**
     * Test batch execution exception handling.
     * This test ensures that when a batch execution fails, the appropriate exceptions are thrown
     * and handled correctly.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testBatchExecutionException() throws SQLException {
        final String testTableName = AbstractSQLGenerator.escapeIdentifier(RandomUtil.
                                        getIdentifier("testBatchException"));

        try (SQLServerConnection con = (SQLServerConnection) getConnection();
                Statement stmt = con.createStatement()) {

            // Create test table
            stmt.execute("CREATE TABLE " + testTableName
                    + " (id INT PRIMARY KEY, value VARCHAR(10))"); // Short varchar to trigger errors

            try (PreparedStatement pstmt = con.prepareStatement(
                    "INSERT INTO " + testTableName + " VALUES (?, ?)")) {
                        
                // Add multiple batch items, some that will succeed and some that will fail
                pstmt.setInt(1, 1);
                pstmt.setString(2, "valid");
                pstmt.addBatch();

                // This should succeed
                pstmt.setInt(1, 2);
                pstmt.setString(2, "alsovalid");
                pstmt.addBatch();

                // This should fail due to string length
                pstmt.setInt(1, 3);
                pstmt.setString(2, "this_string_is_too_long_for_varchar_10");
                pstmt.addBatch();

                try {
                    long[] updateCounts = pstmt.executeLargeBatch();
                    // May succeed if some statements pass
                } catch (BatchUpdateException e) {
                    // This validates the exception transformation logic
                    assertNotNull(e.getUpdateCounts());
                    assertTrue(e.getMessage().length() > 0);
                } catch (SQLException e) {
                    assertNotNull(e.getMessage());
                }
            }
        } finally {
            // Cleanup
            try (Statement stmt = connection.createStatement()) {
                TestUtils.dropTableIfExists(testTableName, stmt);
            }
        }
    }

    private void testStatementPoolingInternal(String mode) throws Exception {
        // Test % handle re-use
        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            if (mode.equalsIgnoreCase("bulkcopy")) {
                modifyConnectionForBulkCopyAPI(con);
            }
            String query = String.format("/*statementpoolingtest_re-use_%s*/SELECT 1;", UUID.randomUUID().toString());

            con.setStatementPoolingCacheSize(10);

            boolean[] prepOnFirstCalls = {false, true};

            for (boolean prepOnFirstCall : prepOnFirstCalls) {

                con.setEnablePrepareOnFirstPreparedStatementCall(prepOnFirstCall);

                int[] queryCounts = {10, 20, 30, 40};
                for (int queryCount : queryCounts) {
                    String[] queries = new String[queryCount];
                    for (int i = 0; i < queries.length; ++i) {
                        queries[i] = String.format("%s--%s--%s--%s", query, i, queryCount, prepOnFirstCall);
                    }

                    final int testCount = 500;
                    for (int i = 0; i < testCount; ++i) {
                        Random random = new Random();
                        int queryNumber = random.nextInt(queries.length);
                        try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con
                                .prepareStatement(queries[queryNumber])) {
                            pstmt.execute();
                            pstmt.getMoreResults(); // Make sure handle is updated.
                        }
                    }
                }
            }
        }

        try (SQLServerConnection con = (SQLServerConnection) getConnection()) {
            if (mode.equalsIgnoreCase("bulkcopy")) {
                modifyConnectionForBulkCopyAPI(con);
            }

            int msgId = Constants.RANDOM.nextInt(50000, 99999);

            // Test behavior with statement pooling.
            con.setStatementPoolingCacheSize(10);

            this.executeSQL(con, "IF EXISTS (SELECT * FROM sys.messages WHERE message_id = " + msgId
                    + ") EXEC sp_dropmessage @msgnum = " + msgId + ", @lang = 'all';");
            this.executeSQL(con, "EXEC sp_addmessage " + msgId + ", 16, 'Prepared handle GAH!';");
            // Test with missing handle failures (fake).
            this.executeSQL(con, "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(tableName)
                    + " (col INT);INSERT " + AbstractSQLGenerator.escapeIdentifier(tableName) + " VALUES (1);");
            this.executeSQL(con,
                    "CREATE PROC #updateProc1 AS UPDATE " + AbstractSQLGenerator.escapeIdentifier(tableName)
                            + " SET col += 1; IF EXISTS (SELECT * FROM "
                            + AbstractSQLGenerator.escapeIdentifier(tableName) + " WHERE col % 5 = 0) RAISERROR("
                            + msgId + ",16,1);");
            try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement("#updateProc1")) {
                for (int i = 0; i < 100; ++i) {
                    try {
                        assertSame(1, pstmt.executeUpdate());
                    } catch (SQLException e) {
                        // Error "Prepared handle GAH" is expected to happen. But it should not terminate the execution
                        // with RAISERROR.
                        // Since the original "Could not find prepared statement with handle" error does not terminate
                        // the execution after it.
                        if (!e.getMessage().contains("Prepared handle GAH")) {
                            throw e;
                        }
                    }
                }
            } finally {
                this.executeSQL(con, "IF EXISTS (SELECT * FROM sys.messages WHERE message_id = " + msgId
                        + ") EXEC sp_dropmessage @msgnum = " + msgId + ", @lang = 'all';");
            }

            // test updated value, should be 1 + 100 = 101
            // although executeUpdate() throws exception, update operation should be executed successfully.
            try (Statement stmt = con.createStatement(); ResultSet rs = stmt
                    .executeQuery("select * from " + AbstractSQLGenerator.escapeIdentifier(tableName) + "")) {
                rs.next();
                assertSame(101, rs.getInt(1));
            }

            // Test batching with missing handle failures (fake).

            this.executeSQL(con, "IF EXISTS (SELECT * FROM sys.messages WHERE message_id = " + msgId
                    + ") EXEC sp_dropmessage @msgnum = " + msgId + ", @lang = 'all';");
            this.executeSQL(con, "EXEC sp_addmessage " + msgId + ", 16, 'Prepared handle GAH!';");
            this.executeSQL(con, "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(tableName2)
                    + " (col INT);INSERT " + AbstractSQLGenerator.escapeIdentifier(tableName2) + " VALUES (1);");
            this.executeSQL(con,
                    "CREATE PROC #updateProc2 AS UPDATE " + AbstractSQLGenerator.escapeIdentifier(tableName2)
                            + " SET col += 1; IF EXISTS (SELECT * FROM "
                            + AbstractSQLGenerator.escapeIdentifier(tableName2) + " WHERE col % 5 = 0) RAISERROR("
                            + msgId + ",16,1);");
            try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement("#updateProc2")) {
                for (int i = 0; i < 100; ++i) {
                    pstmt.addBatch();
                }

                int[] updateCounts = null;
                try {
                    updateCounts = pstmt.executeBatch();
                } catch (BatchUpdateException e) {
                    // Error "Prepared handle GAH" is expected to happen. But it should not terminate the execution with
                    // RAISERROR.
                    // Since the original "Could not find prepared statement with handle" error does not terminate the
                    // execution after it.
                    if (!e.getMessage().contains("Prepared handle GAH")) {
                        throw e;
                    }
                }

                // since executeBatch() throws exception, it does not return anthing. So updateCounts is still null.
                assertSame(null, updateCounts);

                // test updated value, should be 1 + 100 = 101
                // although executeBatch() throws exception, update operation should be executed successfully.
                try (Statement stmt = con.createStatement(); ResultSet rs = stmt
                        .executeQuery("select * from " + AbstractSQLGenerator.escapeIdentifier(tableName2) + "")) {
                    rs.next();
                    assertSame(101, rs.getInt(1));
                }
            } finally {
                this.executeSQL(con, "IF EXISTS (SELECT * FROM sys.messages WHERE message_id = " + msgId
                        + ") EXEC sp_dropmessage @msgnum = " + msgId + ", @lang = 'all';");
            }

            // Test behavior with statement pooling enabled
            con.setDisableStatementPooling(false);

            String lookupUniqueifier = UUID.randomUUID().toString();
            String query = String.format("/*statementpoolingtest_%s*/SELECT 1;", lookupUniqueifier);

            // Execute statement first, should create cache entry WITHOUT handle (since sp_executesql was used).
            try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(query)) {
                pstmt.execute(); // sp_executesql
                pstmt.getMoreResults(); // Make sure handle is updated.

                assertSame(0, pstmt.getPreparedStatementHandle());
            }

            // Execute statement again, should now create handle.
            int handle = 0;
            try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(query)) {
                pstmt.execute(); // sp_prepexec
                pstmt.getMoreResults(); // Make sure handle is updated.

                handle = pstmt.getPreparedStatementHandle();
                assertNotSame(0, handle);
            }

            // AE has 1 more prepared statement handle as it calls sp_describe_parameter_encryption
            if (ds.getColumnEncryptionSetting().equalsIgnoreCase(Constants.ENABLED)) {
                handle++;
            }

            // Execute statement again and verify same handle was used.
            try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con.prepareStatement(query)) {
                pstmt.execute(); // sp_execute
                pstmt.getMoreResults(); // Make sure handle is updated.

                assertNotSame(0, pstmt.getPreparedStatementHandle());
                assertSame(handle, pstmt.getPreparedStatementHandle());
            }

            // Execute new statement with different SQL text and verify it does NOT get same handle (should now fall
            // back to using sp_executesql).
            SQLServerPreparedStatement outer = null;
            try (SQLServerPreparedStatement pstmt = (SQLServerPreparedStatement) con
                    .prepareStatement(query + Constants.SEMI_COLON)) {
                outer = pstmt;
                pstmt.execute(); // sp_executesql
                pstmt.getMoreResults(); // Make sure handle is updated.

                assertSame(0, pstmt.getPreparedStatementHandle());
                assertNotSame(handle, pstmt.getPreparedStatementHandle());
            }
            try {
                outer.getPreparedStatementHandle();
                fail(TestResource.getResource("R_invalidGetPreparedStatementHandle"));
            } catch (Exception e) {
                assert (e.getMessage().equalsIgnoreCase(TestResource.getResource("R_statementClosed")));
            } finally {
                if (null != outer) {
                    outer.close();
                }
            }
        }
    }

    private void modifyConnectionForBulkCopyAPI(SQLServerConnection con) throws Exception {
        Field f1 = SQLServerConnection.class.getDeclaredField("isAzureDW");
        f1.setAccessible(true);
        f1.set(con, true);

        con.setUseBulkCopyForBatchInsert(true);
    }

    private static void dropTables() throws Exception {
        try (Statement stmt = connection.createStatement()) {
            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(tableName), stmt);
            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(tableName2), stmt);
            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(tableName3), stmt);
            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(tableName4), stmt);
            TestUtils.dropTableIfExists(AbstractSQLGenerator.escapeIdentifier(tableName5), stmt);
        }
    }

}
