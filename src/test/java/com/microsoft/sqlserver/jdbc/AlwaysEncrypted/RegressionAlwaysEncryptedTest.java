/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc.AlwaysEncrypted;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;

import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import com.microsoft.sqlserver.jdbc.RandomUtil;
import com.microsoft.sqlserver.jdbc.SQLServerColumnEncryptionKeyStoreProvider;
import com.microsoft.sqlserver.jdbc.SQLServerConnection;
import com.microsoft.sqlserver.jdbc.SQLServerException;
import com.microsoft.sqlserver.jdbc.SQLServerPreparedStatement;
import com.microsoft.sqlserver.jdbc.SQLServerResultSet;
import com.microsoft.sqlserver.jdbc.TestUtils;
import com.microsoft.sqlserver.testframework.AbstractSQLGenerator;
import com.microsoft.sqlserver.testframework.AbstractTest;
import com.microsoft.sqlserver.testframework.Constants;
import com.microsoft.sqlserver.testframework.PrepUtil;

import microsoft.sql.DateTimeOffset;


@RunWith(Parameterized.class)
@Tag(Constants.xSQLv11)
@Tag(Constants.xSQLv12)
@Tag(Constants.xAzureSQLDW)
@Tag(Constants.xAzureSQLDB)
@Tag(Constants.reqExternalSetup)
@Tag(Constants.alwaysEncrypted)
public class RegressionAlwaysEncryptedTest extends AESetup {
    static String numericTable[][] = {{"Bit", "bit"}, {"Tinyint", "tinyint"}, {"Smallint", "smallint"},};

    static String dateTable[][] = {{"Date", "date"},

    };

    static String charTable[][] = {{"Char", "char(20) COLLATE Latin1_General_BIN2"},
            {"Varchar", "varchar(50) COLLATE Latin1_General_BIN2"},};

    static String stringTable[][] = {{"VarcharMax", "varchar(max)"},};

    static String stringVaryLengthTable[][] = {{"VarcharMax", "varchar(max) COLLATE Latin1_General_BIN2"},};

    @ParameterizedTest
    @MethodSource("enclaveParams")
    public void alwaysEncrypted1(String serverName, String url, String protocol) throws Exception {
        setAEConnectionString(serverName, url, protocol);
        try (Connection connection = PrepUtil
                .getConnection(AETestConnectionString + ";columnEncryptionSetting=enabled;", AEInfo);
                Statement stmt = connection.createStatement()) {
            dropTables(stmt);
            try {
                createTable(NUMERIC_TABLE_AE, cekJks, numericTable);

                populateNumericTable(connection);
                verifyNumericTable(connection, false);

                dropTables(stmt);
                createTable(DATE_TABLE_AE, cekJks, dateTable);

                populateDateTable(connection);
                verifyDateTable(connection);

                dropTables(stmt);
                createTable(NUMERIC_TABLE_AE, cekJks, numericTable);

                populateNumericTableWithNull(connection);
                verifyNumericTable(connection, true);
            } finally {
                dropTables(stmt);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("enclaveParams")
    public void alwaysEncrypted2(String serverName, String url, String protocol) throws Exception {
        setAEConnectionString(serverName, url, protocol);
        try (Connection connection = PrepUtil
                .getConnection(AETestConnectionString + ";columnEncryptionSetting=enabled;", AEInfo);
                Statement stmt = connection.createStatement()) {
            dropTables(stmt);
            try {
                createTable(CHAR_TABLE_AE, cekJks, charTable);
                populateCharTable(connection);
                verifyCharTable(connection);

                dropTables(stmt);
                createTable(DATE_TABLE_AE, cekJks, dateTable);
                populateDateTable(connection);
                verifyDateTable(connection);

                dropTables(stmt);
                createTable(NUMERIC_TABLE_AE, cekJks, numericTable);
                populateNumericTableSpecificSetter(connection);
                verifyNumericTable(connection, false);
            } finally {
                dropTables(stmt);
            }
        }
    }

    private void populateDateTable(Connection connection) throws SQLException {
        String sql = "insert into " + DATE_TABLE_AE + " values( " + "?,?,?" + ")";
        try (PreparedStatement sqlPstmt = connection.prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY, connection.getHoldability())) {
            sqlPstmt.setObject(1, Constants.DATE);
            sqlPstmt.setObject(2, Constants.DATE);
            sqlPstmt.setObject(3, Constants.DATE);
            sqlPstmt.executeUpdate();
        }
    }

    private void populateCharTable(Connection connection) throws SQLException {
        String sql = "insert into " + CHAR_TABLE_AE + " values( " + "?,?,?,?,?,?" + ")";
        try (PreparedStatement sqlPstmt = connection.prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY, connection.getHoldability())) {
            sqlPstmt.setObject(1, "hi");
            sqlPstmt.setObject(2, "sample");
            sqlPstmt.setObject(3, "hey");
            sqlPstmt.setObject(4, "test");
            sqlPstmt.setObject(5, "hello");
            sqlPstmt.setObject(6, "caching");
            sqlPstmt.executeUpdate();
        }
    }

    private void populateNumericTable(Connection connection) throws SQLException {
        String sql = "insert into " + NUMERIC_TABLE_AE + " values(?,?,?,?,?,?,?,?,?)";
        try (PreparedStatement sqlPstmt = connection.prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY, connection.getHoldability())) {
            sqlPstmt.setObject(1, true);
            sqlPstmt.setObject(2, false);
            sqlPstmt.setObject(3, true);
            Integer value = 255;
            sqlPstmt.setObject(4, value.shortValue(), JDBCType.TINYINT);
            sqlPstmt.setObject(5, value.shortValue(), JDBCType.TINYINT);
            sqlPstmt.setObject(6, value.shortValue(), JDBCType.TINYINT);
            sqlPstmt.setObject(7, Short.valueOf("127"), JDBCType.SMALLINT);
            sqlPstmt.setObject(8, Short.valueOf("127"), JDBCType.SMALLINT);
            sqlPstmt.setObject(9, Short.valueOf("127"), JDBCType.SMALLINT);
            sqlPstmt.executeUpdate();
        }
    }

    private void populateNumericTableSpecificSetter(Connection connection) throws SQLException {
        String sql = "insert into " + NUMERIC_TABLE_AE + " values( " + "?,?,?,?,?,?,?,?,?" + ")";
        try (PreparedStatement sqlPstmt = connection.prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY, connection.getHoldability())) {
            sqlPstmt.setBoolean(1, true);
            sqlPstmt.setBoolean(2, false);
            sqlPstmt.setBoolean(3, true);
            Integer value = 255;
            sqlPstmt.setShort(4, value.shortValue());
            sqlPstmt.setShort(5, value.shortValue());
            sqlPstmt.setShort(6, value.shortValue());
            sqlPstmt.setByte(7, Byte.valueOf("127"));
            sqlPstmt.setByte(8, Byte.valueOf("127"));
            sqlPstmt.setByte(9, Byte.valueOf("127"));
            sqlPstmt.executeUpdate();
        }
    }

    private void populateNumericTableWithNull(Connection connection) throws SQLException {
        String sql = "insert into " + NUMERIC_TABLE_AE + " values( " + "?,?,?" + ",?,?,?" + ",?,?,?" + ")";
        try (PreparedStatement sqlPstmt = connection.prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY, connection.getHoldability())) {
            sqlPstmt.setObject(1, null, java.sql.Types.BIT);
            sqlPstmt.setObject(2, null, java.sql.Types.BIT);
            sqlPstmt.setObject(3, null, java.sql.Types.BIT);
            sqlPstmt.setObject(4, null, java.sql.Types.TINYINT);
            sqlPstmt.setObject(5, null, java.sql.Types.TINYINT);
            sqlPstmt.setObject(6, null, java.sql.Types.TINYINT);
            sqlPstmt.setObject(7, null, java.sql.Types.SMALLINT);
            sqlPstmt.setObject(8, null, java.sql.Types.SMALLINT);
            sqlPstmt.setObject(9, null, java.sql.Types.SMALLINT);
            sqlPstmt.executeUpdate();
        }
    }

    private void verifyDateTable(Connection connection) throws SQLException {
        try (Statement stmt = connection.createStatement(ResultSet.TYPE_SCROLL_SENSITIVE, ResultSet.CONCUR_UPDATABLE);
                ResultSet rs = stmt.executeQuery("select * from " + DATE_TABLE_AE)) {
            while (rs.next()) {
                // VSTS BUG 5268
                // assertEquals(date.getTime(), ((Date) rs.getObject(1)).getTime());
            }
        }
    }

    private void verifyCharTable(Connection connection) throws SQLException {
        try (Statement stmt = connection.createStatement(ResultSet.TYPE_SCROLL_SENSITIVE, ResultSet.CONCUR_UPDATABLE);
                ResultSet rs = stmt.executeQuery("select * from " + CHAR_TABLE_AE)) {
            while (rs.next()) {
                assertEquals("hi                  ", rs.getObject(1));
                assertEquals("sample              ", rs.getObject(2));
                assertEquals("hey                 ", rs.getObject(3));
                assertEquals("test", rs.getObject(4));
                assertEquals("hello", rs.getObject(5));
                assertEquals("caching", rs.getObject(6));
            }
        }
    }

    private void verifyNumericTable(Connection connection, boolean isNull) throws SQLException {
        try (Statement stmt = connection.createStatement(ResultSet.TYPE_SCROLL_SENSITIVE, ResultSet.CONCUR_UPDATABLE);
                ResultSet rs = stmt.executeQuery("select * from " + NUMERIC_TABLE_AE)) {
            while (rs.next()) {
                if (isNull) {
                    assertEquals(null, rs.getObject(1));
                    assertEquals(null, rs.getObject(2));
                    assertEquals(null, rs.getObject(3));
                    assertEquals(null, rs.getObject(4));
                    assertEquals(null, rs.getObject(5));
                    assertEquals(null, rs.getObject(6));
                    assertEquals(null, rs.getObject(7));
                    assertEquals(null, rs.getObject(8));
                    assertEquals(null, rs.getObject(9));
                } else {
                    assertEquals(true, rs.getObject(1));
                    assertEquals(false, rs.getObject(2));
                    assertEquals(true, rs.getObject(3));
                    assertEquals((short) 255, rs.getObject(4));
                    assertEquals((short) 255, rs.getObject(5));
                    assertEquals((short) 255, rs.getObject(6));
                    assertEquals((short) 127, rs.getObject(7));
                    assertEquals((short) 127, rs.getObject(8));
                    assertEquals((short) 127, rs.getObject(9));
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("enclaveParams")
    public void testStringColumnEncryptWithVaryLength(String serverName, String url, String protocol) throws Exception {
        setAEConnectionString(serverName, url, protocol);
        try (Connection connection = PrepUtil
                .getConnection(AETestConnectionString + ";columnEncryptionSetting=enabled;", AEInfo);
                Statement stmt = connection.createStatement()) {
            dropTables(stmt);

            createTable(VARY_STRING_TABLE_AE, cekJks, stringVaryLengthTable);

            try {
                verifyStringTable(connection, false);
            } finally {
                dropTables(stmt);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("enclaveParams")
    public void testStringColumnEncryptWithVaryLengthClearParam(String serverName, String url,
            String protocol) throws Exception {
        setAEConnectionString(serverName, url, protocol);
        try (Connection connection = PrepUtil
                .getConnection(AETestConnectionString + ";columnEncryptionSetting=enabled;", AEInfo);
                Statement stmt = connection.createStatement()) {
            dropTables(stmt);

            createTable(VARY_STRING_TABLE_AE, cekJks, stringVaryLengthTable);
            try {
                verifyStringTable(connection, true);
            } finally {
                dropTables(stmt);
            }
        }
    }

    private void verifyStringTable(Connection connection, boolean enableClearParameters) throws SQLException {
        String sql = "insert into " + VARY_STRING_TABLE_AE + " values(?, ?, ?)";

        try (PreparedStatement sqlPstmt = connection.prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY, connection.getHoldability())) {
            String data1 = "a";

            if (enableClearParameters) {
                sqlPstmt.clearParameters();
            }
            sqlPstmt.setString(1, data1);
            sqlPstmt.setString(2, data1);
            sqlPstmt.setString(3, data1);
            sqlPstmt.executeUpdate();

            String data2 = data1 + "aa";
            if (enableClearParameters) {
                sqlPstmt.clearParameters();
            }
            sqlPstmt.setString(1, data2);
            sqlPstmt.setString(2, data2);
            sqlPstmt.setString(3, data2);
            sqlPstmt.executeUpdate();

            String data3 = data2 + "aaa";
            if (enableClearParameters) {
                sqlPstmt.clearParameters();
            }
            sqlPstmt.setString(1, data3);
            sqlPstmt.setString(2, data3);
            sqlPstmt.setString(3, data3);
            sqlPstmt.executeUpdate();
        }
    }

    public static void dropTables(Statement stmt) throws SQLException {
        TestUtils.dropTableIfExists(DATE_TABLE_AE, stmt);
        TestUtils.dropTableIfExists(CHAR_TABLE_AE, stmt);
        TestUtils.dropTableIfExists(NUMERIC_TABLE_AE, stmt);
        TestUtils.dropTableIfExists(VARY_STRING_TABLE_AE, stmt);
    }
}


/**
 * SQL Server regression tests for Always Encrypted normalization (issue 3104).
 *
 * The varchar tests must be run against databases with the indicated default code pages: RPC parameters use the
 * database collation, not the column collation. Each incompatible code page is reported as a skipped test.
 */
@Tag(Constants.xSQLv11)
@Tag(Constants.xSQLv12)
@Tag(Constants.xAzureSQLDW)
@Tag(Constants.reqExternalSetup)
@Tag(Constants.alwaysEncrypted)
class NormalizationTest extends AbstractTest {
    private static final String PROVIDER = "JDBC_NORMALIZATION_TEST";
    private static final byte[] CEK = new byte[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
            20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31};
    private static final String CMK = identifier("AE3104_CMK");
    private static final String KEY = identifier("AE3104_CEK");
    private static boolean masterKeyCreated;
    private static boolean encryptionKeyCreated;

    private static String identifier(String prefix) {
        return AbstractSQLGenerator.escapeIdentifier(RandomUtil.getIdentifier(prefix));
    }

    @BeforeAll
    public static void createKeys() throws Exception {
        try (SQLServerConnection con = open(false); Statement stmt = con.createStatement()) {
            stmt.execute("CREATE COLUMN MASTER KEY " + CMK + " WITH (KEY_STORE_PROVIDER_NAME = '" + PROVIDER
                    + "', KEY_PATH = 'test-key')");
            masterKeyCreated = true;
            stmt.execute("CREATE COLUMN ENCRYPTION KEY " + KEY + " WITH VALUES (COLUMN_MASTER_KEY = " + CMK
                    + ", ALGORITHM = 'RSA_OAEP', ENCRYPTED_VALUE = 0x01020304)");
            encryptionKeyCreated = true;
        }
    }

    @AfterAll
    public static void dropKeys() throws Exception {
        if (masterKeyCreated || encryptionKeyCreated) {
            try (SQLServerConnection con = open(false); Statement stmt = con.createStatement()) {
                if (encryptionKeyCreated) {
                    stmt.execute("DROP COLUMN ENCRYPTION KEY " + KEY);
                }
                if (masterKeyCreated) {
                    stmt.execute("DROP COLUMN MASTER KEY " + CMK);
                }
            }
        }
    }

    private static SQLServerConnection open(boolean encrypted) throws SQLException {
        return open(encrypted, false);
    }

    private static SQLServerConnection open(boolean encrypted, boolean sendUnicode) throws SQLException {
        String url = TestUtils.addOrOverrideProperty(connectionString, "columnEncryptionSetting",
                encrypted ? "Enabled" : "Disabled");
        url = TestUtils.addOrOverrideProperty(url, "sendStringParametersAsUnicode", Boolean.toString(sendUnicode));
        SQLServerConnection con = PrepUtil.getConnection(url);
        if (encrypted) {
            try {
                con.registerColumnEncryptionKeyStoreProvidersOnConnection(
                        Collections.singletonMap(PROVIDER, new TestKeyProvider()));
            } catch (SQLException e) {
                con.close();
                throw e;
            }
        }
        return con;
    }

    private static final class TestKeyProvider extends SQLServerColumnEncryptionKeyStoreProvider {
        private String name = PROVIDER;

        @Override
        public void setName(String name) {
            this.name = name;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public byte[] decryptColumnEncryptionKey(String path, String algorithm,
                byte[] encryptedKey) throws SQLServerException {
            return CEK.clone();
        }

        @Override
        public byte[] encryptColumnEncryptionKey(String path, String algorithm, byte[] key) throws SQLServerException {
            return new byte[] {1, 2, 3, 4};
        }

        @Override
        public boolean verifyColumnMasterKeyMetadata(String path, boolean allowEnclave,
                byte[] signature) throws SQLServerException {
            return false;
        }
    }

    private static void requireCodePage(SQLServerConnection con, int codePage) throws SQLException {
        try (Statement stmt = con.createStatement(); ResultSet rs = stmt.executeQuery(
                "SELECT COLLATIONPROPERTY(CONVERT(sysname, DATABASEPROPERTYEX(DB_NAME(), 'Collation')), 'CodePage')")) {
            assertTrue(rs.next());
            int actual = rs.getInt(1);
            assumeTrue(actual == codePage, "Requires database code page " + codePage + "; actual " + actual);
        }
    }

    private static String encryptedColumn(String type) {
        return type + " ENCRYPTED WITH (COLUMN_ENCRYPTION_KEY = " + KEY
                + ", ENCRYPTION_TYPE = DETERMINISTIC, ALGORITHM = 'AEAD_AES_256_CBC_HMAC_SHA_256')";
    }

    private static void createTable(SQLServerConnection con, String table, String type) throws SQLException {
        try (Statement stmt = con.createStatement()) {
            stmt.execute("CREATE TABLE " + table + " (id int NOT NULL PRIMARY KEY, v " + encryptedColumn(type) + ")");
        }
    }

    private static void dropTable(SQLServerConnection con, String table) throws SQLException {
        try (Statement stmt = con.createStatement()) {
            TestUtils.dropTableIfExists(table, stmt);
        }
    }

    @ParameterizedTest(name = "sendStringParametersAsUnicode={0}")
    @ValueSource(booleans = {false, true})
    public void cp1252StringsAndUnicodeControls(boolean sendUnicode) throws Exception {
        try (SQLServerConnection con = open(true, sendUnicode); SQLServerConnection raw = open(false)) {
            requireCodePage(con, 1252);
            testStrings(con, raw, "varchar(100) COLLATE Latin1_General_BIN2", Charset.forName("windows-1252"),
                    "na\u00efve caf\u00e9", "na\u00efve caf\u00e9", Types.VARCHAR);
            testStrings(con, raw, "char(20) COLLATE Latin1_General_BIN2", Charset.forName("windows-1252"), "caf\u00e9",
                    "caf\u00e9" + repeat(" ", 16), Types.CHAR);
            testStrings(con, raw, "nvarchar(100) COLLATE Latin1_General_BIN2", StandardCharsets.UTF_16LE,
                    "\u041f\u0440\u0438\u0432\u0435\u0442 \u3053\u3093",
                    "\u041f\u0440\u0438\u0432\u0435\u0442 \u3053\u3093", Types.NVARCHAR);
        }
    }

    @ParameterizedTest(name = "sendStringParametersAsUnicode={0}")
    @ValueSource(booleans = {false, true})
    public void cp932StringsAcross8000ByteBoundary(boolean sendUnicode) throws Exception {
        try (SQLServerConnection con = open(true, sendUnicode); SQLServerConnection raw = open(false)) {
            requireCodePage(con, 932);
            Charset charset = Charset.forName("windows-31j");
            testStrings(con, raw, "varchar(100) COLLATE Japanese_BIN2", charset, "\u3053\u3093\u306b\u3061\u306f",
                    "\u3053\u3093\u306b\u3061\u306f", Types.VARCHAR);
            testStrings(con, raw, "char(20) COLLATE Japanese_BIN2", charset, "cat", "cat" + repeat(" ", 17),
                    Types.CHAR);
            for (int count : new int[] {4000, 4001, 4900}) {
                String value = repeat("\u3042", count);
                assertEquals(count * 2, value.getBytes(charset).length);
                testStrings(con, raw, "varchar(max) COLLATE Japanese_BIN2", charset, value, value, Types.LONGVARCHAR);
            }
        }
    }

    @ParameterizedTest(name = "sendStringParametersAsUnicode={0}")
    @ValueSource(booleans = {false, true})
    @Tag(Constants.xSQLv14)
    public void utf8StringsAcross8000ByteBoundary(boolean sendUnicode) throws Exception {
        try (SQLServerConnection con = open(true, sendUnicode); SQLServerConnection raw = open(false)) {
            requireCodePage(con, 65001);
            String text = "\u041f\u0440\u0438\u0432\u0435\u0442 \u3053\u3093";
            assertEquals(19, text.getBytes(StandardCharsets.UTF_8).length);
            testStrings(con, raw, "varchar(100) COLLATE Latin1_General_100_BIN2_UTF8", StandardCharsets.UTF_8, text,
                    text, Types.VARCHAR);
            testStrings(con, raw, "char(20) COLLATE Latin1_General_100_BIN2_UTF8", StandardCharsets.UTF_8, "cat",
                    "cat" + repeat(" ", 17), Types.CHAR);
            String longValue = repeat("\u00e9", 3500) + repeat("a", 3500);
            assertEquals(7000, longValue.length());
            assertEquals(10500, longValue.getBytes(StandardCharsets.UTF_8).length);
            testStrings(con, raw, "varchar(max) COLLATE Latin1_General_100_BIN2_UTF8", StandardCharsets.UTF_8,
                    longValue, longValue, Types.LONGVARCHAR);
        }
    }

    private static String repeat(String value, int count) {
        StringBuilder result = new StringBuilder(value.length() * count);
        for (int i = 0; i < count; i++) {
            result.append(value);
        }
        return result.toString();
    }

    private static void testStrings(SQLServerConnection con, SQLServerConnection raw, String type, Charset charset,
            String value, String expected, int jdbcType) throws Exception {
        String table = identifier("AE3104_String");
        try {
            createTable(con, table, type);
            try (PreparedStatement insert = con.prepareStatement("INSERT INTO " + table + " VALUES (?, ?)");
                    PreparedStatement read = con.prepareStatement("SELECT v FROM " + table + " WHERE id = ?");
                    PreparedStatement readRaw = raw.prepareStatement("SELECT v FROM " + table + " WHERE id = ?")) {
                for (int mode = 0; mode < 4; mode++) {
                    insert.setInt(1, mode);
                    if (mode == 0) {
                        if (jdbcType == Types.NVARCHAR) {
                            insert.setNString(2, value);
                        } else {
                            insert.setString(2, value);
                        }
                    } else if (mode == 1) {
                        insert.setObject(2, value, jdbcType);
                    } else if (mode == 2) {
                        insert.setObject(2, value, jdbcType == Types.LONGVARCHAR ? Types.VARCHAR : jdbcType);
                    } else {
                        insert.setNull(2, jdbcType);
                    }
                    assertEquals(1, insert.executeUpdate());
                    read.setInt(1, mode);
                    readRaw.setInt(1, mode);
                    try (ResultSet rs = read.executeQuery(); ResultSet bytes = readRaw.executeQuery()) {
                        assertTrue(rs.next());
                        assertTrue(bytes.next());
                        if (mode == 3) {
                            assertNull(rs.getString(1));
                            assertNull(bytes.getBytes(1));
                        } else {
                            assertEquals(expected, rs.getString(1));
                            assertCiphertext(value.getBytes(charset), bytes.getBytes(1));
                        }
                    }
                }
            }
        } finally {
            dropTable(con, table);
        }
    }

    @Test
    public void decimalAndNumericUseSeventeenBytePlaintext() throws Exception {
        // SqlClient vector published in tediousjs/tedious#1835.
        byte[] vectorKey = hex("ad010a1798d07ec12264fdaf2f1411f97b9549ad022d698392a6e9c4d02baa5c");
        byte[] vectorCell = hex("01a095c25a4dee8ee887734ec2a17ded06cc0c52c9522812cdc822616e528c7bd2"
                + "9e193fd078dec6e36638a9858e6bfaadacfe96c5ab218b647155c7a785e49a2d01e4a9f2fdc2690b97c7a71142a54f35");
        assertArrayEquals(vectorCell, referenceEncrypt(decimalBytes(new BigDecimal("12345678.91")), vectorKey));
        try (SQLServerConnection con = open(true); SQLServerConnection raw = open(false)) {
            testDecimals(con, raw, "decimal(10,2)", 10, Types.DECIMAL,
                    new String[] {"12345678.91", "-12345678.91", "0.00"});
            testDecimals(con, raw, "numeric(38,2)", 38, Types.NUMERIC, new String[] {"12345678.91", "-12345678.91",
                    "0.00", "999999999999999999999999999999999999.99", "-999999999999999999999999999999999999.99"});
        }
    }

    private static void testDecimals(SQLServerConnection con, SQLServerConnection raw, String type, int precision,
            int jdbcType, String[] values) throws Exception {
        String table = identifier("AE3104_Decimal");
        try {
            createTable(con, table, type);
            try (SQLServerPreparedStatement insert = (SQLServerPreparedStatement) con
                    .prepareStatement("INSERT INTO " + table + " VALUES (?, ?)");
                    PreparedStatement read = con.prepareStatement("SELECT v FROM " + table + " WHERE id = ?");
                    PreparedStatement readRaw = raw.prepareStatement("SELECT v FROM " + table + " WHERE id = ?");
                    SQLServerPreparedStatement predicate = (SQLServerPreparedStatement) con
                            .prepareStatement("SELECT id FROM " + table + " WHERE v = ?")) {
                for (int i = 0; i < values.length; i++) {
                    BigDecimal value = new BigDecimal(values[i]);
                    insert.setInt(1, i);
                    if (jdbcType == Types.DECIMAL) {
                        insert.setBigDecimal(2, value, precision, 2);
                    } else {
                        insert.setObject(2, value, jdbcType, precision, 2);
                    }
                    assertEquals(1, insert.executeUpdate());
                    read.setInt(1, i);
                    readRaw.setInt(1, i);
                    try (ResultSet rs = read.executeQuery(); ResultSet bytes = readRaw.executeQuery()) {
                        assertTrue(rs.next());
                        assertTrue(bytes.next());
                        assertEquals(value, rs.getBigDecimal(1));
                        assertCiphertext(decimalBytes(value), bytes.getBytes(1));
                        assertEquals(81, bytes.getBytes(1).length);
                    }
                    predicate.setObject(1, value, jdbcType, precision, 2);
                    try (ResultSet rs = predicate.executeQuery()) {
                        assertTrue(rs.next());
                        assertEquals(i, rs.getInt(1));
                    }
                }
            }
        } finally {
            dropTable(con, table);
        }
    }

    private static byte[] decimalBytes(BigDecimal value) {
        byte[] result = new byte[17];
        result[0] = (byte) (value.signum() < 0 ? 0 : 1);
        BigInteger magnitude = value.unscaledValue().abs();
        for (int i = 1; i < result.length; i++) {
            result[i] = magnitude.byteValue();
            magnitude = magnitude.shiftRight(8);
        }
        assertEquals(BigInteger.ZERO, magnitude);
        return result;
    }

    @Test
    public void temporalRoundingAcrossMidnightAndMaximumDate() throws Exception {
        try (SQLServerConnection con = open(true); SQLServerConnection raw = open(false)) {
            for (int scale = 0; scale <= 7; scale++) {
                testTemporal(con, raw, scale);
            }
        }
    }

    private static void testTemporal(SQLServerConnection con, SQLServerConnection raw, int scale) throws Exception {
        String table = identifier("AE3104_Time");
        try {
            try (Statement stmt = con.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id int NOT NULL PRIMARY KEY, d "
                        + encryptedColumn("datetime2(" + scale + ")") + ", o "
                        + encryptedColumn("datetimeoffset(" + scale + ")") + ")");
            }
            LocalDate[] dates = {LocalDate.of(2024, 2, 28), LocalDate.of(2024, 12, 31), LocalDate.of(9999, 12, 31)};
            try (SQLServerPreparedStatement insert = (SQLServerPreparedStatement) con
                    .prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)");
                    PreparedStatement read = con.prepareStatement("SELECT d, o FROM " + table + " WHERE id = ?");
                    PreparedStatement readRaw = raw.prepareStatement("SELECT d, o FROM " + table + " WHERE id = ?")) {
                for (int i = 0; i < dates.length; i++) {
                    LocalDate date = dates[i];
                    LocalDateTime input = date.atTime(23, 59, 59, 999999900);
                    LocalDateTime expected = scale == 7 ? input : (date.getYear() == 9999 ? date.atTime(23, 59, 59,
                            lastFraction(scale)) : date.plusDays(1).atStartOfDay());
                    insert.setInt(1, i);
                    insert.setTimestamp(2, Timestamp.valueOf(input), scale);
                    insert.setDateTimeOffset(3, DateTimeOffset.valueOf(input.atOffset(java.time.ZoneOffset.UTC)),
                            scale);
                    assertEquals(1, insert.executeUpdate());
                    read.setInt(1, i);
                    readRaw.setInt(1, i);
                    try (SQLServerResultSet rs = (SQLServerResultSet) read.executeQuery();
                            ResultSet bytes = readRaw.executeQuery()) {
                        assertTrue(rs.next());
                        assertTrue(bytes.next());
                        assertEquals(expected, rs.getTimestamp(1).toLocalDateTime(), "datetime2 scale " + scale);
                        assertEquals(expected.atOffset(java.time.ZoneOffset.UTC),
                                rs.getDateTimeOffset(2).getOffsetDateTime(), "datetimeoffset scale " + scale);
                        assertCiphertext(temporalBytes(expected, false), bytes.getBytes(1));
                        assertCiphertext(temporalBytes(expected, true), bytes.getBytes(2));
                        assertEquals(65, bytes.getBytes(1).length);
                        assertEquals(65, bytes.getBytes(2).length);
                    }
                }
                if (scale == 7) {
                    LocalDateTime input = LocalDateTime.of(2024, 2, 28, 23, 59, 59, 999999950);
                    LocalDateTime expected = LocalDate.of(2024, 2, 29).atStartOfDay();
                    insert.setInt(1, dates.length);
                    insert.setTimestamp(2, Timestamp.valueOf(input), scale);
                    insert.setDateTimeOffset(3, null, scale);
                    assertEquals(1, insert.executeUpdate());
                    read.setInt(1, dates.length);
                    readRaw.setInt(1, dates.length);
                    try (SQLServerResultSet rs = (SQLServerResultSet) read.executeQuery();
                            ResultSet bytes = readRaw.executeQuery()) {
                        assertTrue(rs.next());
                        assertTrue(bytes.next());
                        assertEquals(expected, rs.getTimestamp(1).toLocalDateTime());
                        assertNull(rs.getDateTimeOffset(2));
                        assertCiphertext(temporalBytes(expected, false), bytes.getBytes(1));
                        assertNull(bytes.getBytes(2));
                    }
                }
            }
        } finally {
            dropTable(con, table);
        }
    }

    private static int lastFraction(int scale) {
        int step = 1;
        for (int i = scale; i < 9; i++) {
            step *= 10;
        }
        return 1000000000 - step;
    }

    private static byte[] temporalBytes(LocalDateTime value, boolean offset) {
        byte[] bytes = new byte[offset ? 10 : 8];
        long ticks = value.toLocalTime().toNanoOfDay() / 100;
        for (int i = 0; i < 5; i++) {
            bytes[i] = (byte) (ticks >>> (8 * i));
        }
        long days = value.toLocalDate().toEpochDay() - LocalDate.of(1, 1, 1).toEpochDay();
        for (int i = 0; i < 3; i++) {
            bytes[5 + i] = (byte) (days >>> (8 * i));
        }
        return bytes;
    }

    private static void assertCiphertext(byte[] plaintext, byte[] actual) throws Exception {
        assertEquals(49 + (plaintext.length / 16 + 1) * 16, actual.length);
        assertArrayEquals(referenceEncrypt(plaintext, CEK), actual);
    }

    // Independent implementation of the deterministic AEAD_AES_256_CBC_HMAC_SHA_256 format.
    private static byte[] referenceEncrypt(byte[] plaintext, byte[] key) throws Exception {
        byte[] encryptionKey = deriveKey(key, "encryption");
        byte[] macKey = deriveKey(key, "MAC");
        byte[] ivKey = deriveKey(key, "IV");
        byte[] iv = Arrays.copyOf(hmac(ivKey, plaintext), 16);
        Cipher aes = Cipher.getInstance("AES/CBC/PKCS5Padding");
        aes.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(encryptionKey, "AES"), new IvParameterSpec(iv));
        byte[] ciphertext = aes.doFinal(plaintext);
        ByteArrayOutputStream authenticated = new ByteArrayOutputStream();
        authenticated.write(1);
        authenticated.write(iv);
        authenticated.write(ciphertext);
        authenticated.write(1);
        byte[] tag = hmac(macKey, authenticated.toByteArray());
        ByteArrayOutputStream result = new ByteArrayOutputStream();
        result.write(1);
        result.write(tag);
        result.write(iv);
        result.write(ciphertext);
        return result.toByteArray();
    }

    private static byte[] deriveKey(byte[] key, String purpose) throws Exception {
        String salt = "Microsoft SQL Server cell " + purpose
                + " key with encryption algorithm:AEAD_AES_256_CBC_HMAC_SHA256 and key length:256";
        return hmac(key, salt.getBytes(StandardCharsets.UTF_16LE));
    }

    private static byte[] hex(String value) {
        byte[] result = new byte[value.length() / 2];
        for (int i = 0; i < result.length; i++) {
            result[i] = (byte) Integer.parseInt(value.substring(i * 2, i * 2 + 2), 16);
        }
        return result;
    }

    private static byte[] hmac(byte[] key, byte[] data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data);
    }
}
