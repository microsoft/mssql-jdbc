/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.TimeZone;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;

import com.microsoft.sqlserver.jdbc.SQLServerConnection.CityHash128Key;
import com.microsoft.sqlserver.jdbc.SQLServerConnection.PreparedStatementHandle;


public class SQLServerPreparedStatementUnitTest {
    private SQLServerConnection connection;
    private SQLServerStatement first;
    private SQLServerStatement second;
    private ResultSetMetaData metadata;

    @BeforeEach
    public void setup() throws SQLException {
        connection = mock(SQLServerConnection.class);
        first = mock(SQLServerStatement.class);
        second = mock(SQLServerStatement.class);
        SQLServerResultSet resultSet = mock(SQLServerResultSet.class);
        metadata = mock(ResultSetMetaData.class);
        when(connection.getResponseBuffering()).thenReturn("adaptive");
        when(connection.getPrepareMethod()).thenReturn("prepexec");
        when(connection.createStatement()).thenReturn(first, second);
        when(first.executeQueryInternal(anyString())).thenReturn(resultSet);
        when(second.executeQueryInternal(anyString())).thenReturn(resultSet);
        when(resultSet.getMetaData()).thenReturn(metadata);
    }

    private SQLServerPreparedStatement prepare(String sql) throws SQLServerException {
        return new SQLServerPreparedStatement(connection, sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,
                SQLServerStatementColumnEncryptionSetting.USE_CONNECTION_SETTING);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHandleLookupOnlyConstructsKeyWhenPoolingEnabled(boolean pooling) throws Exception {
        when(connection.isStatementPoolingEnabled()).thenReturn(pooling);
        PreparedStatementHandle handle = mock(PreparedStatementHandle.class);
        when(handle.getHandle()).thenReturn(42);
        when(handle.tryAddReference()).thenReturn(true);
        when(connection.getCachedPreparedStatementHandle(any(CityHash128Key.class)))
                .thenReturn(pooling ? handle : null);
        try (SQLServerPreparedStatement statement = prepare("SELECT ?")) {
            setField(statement, "preparedSQL", "SELECT @P0");
            setField(statement, "preparedTypeDefinitions", "@P0 int");
            // Start after statement construction: the parsed-SQL cache key is independent of handle pooling.
            try (MockedConstruction<CityHash128Key> keys = mockConstruction(CityHash128Key.class)) {
                assertEquals(pooling, reuseCachedHandle(statement, false, false));
                assertEquals(pooling ? 1 : 0, keys.constructed().size());
                assertEquals(pooling ? 42 : 0, statement.getPreparedStatementHandle());
                if (pooling) {
                    verify(connection).getCachedPreparedStatementHandle(keys.constructed().get(0));
                    verify(handle).tryAddReference();
                } else {
                    verify(connection, never()).getCachedPreparedStatementHandle(any(CityHash128Key.class));
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHandleRegistrationOnlyConstructsKeyWhenPoolingEnabled(boolean pooling) throws Exception {
        when(connection.isStatementPoolingEnabled()).thenReturn(pooling);
        TDSReader reader = mock(TDSReader.class);
        when(reader.peekTokenType()).thenReturn(TDS.TDS_RETURN_VALUE, -1);
        when(reader.getCommand()).thenReturn(mock(TDSCommand.class));
        try (SQLServerPreparedStatement statement = prepare("SELECT ?")) {
            setField(statement, "preparedSQL", "SELECT @P0");
            setField(statement, "preparedTypeDefinitions", "@P0 int");
            setField(statement, "expectPrepStmtHandle", true);
            try (MockedConstruction<Parameter> parameters = mockConstruction(Parameter.class,
                    (parameter, context) -> when(parameter.getInt(reader, statement)).thenReturn(42));
                    MockedConstruction<CityHash128Key> keys = mockConstruction(CityHash128Key.class)) {
                assertTrue(statement.consumeExecOutParam(reader));
                assertEquals(42, statement.getPreparedStatementHandle());
                assertEquals(pooling ? 1 : 0, keys.constructed().size());
                if (pooling) {
                    verify(connection).registerCachedPreparedStatementHandle(keys.constructed().get(0), 42, false);
                } else {
                    verify(connection, never()).registerCachedPreparedStatementHandle(any(CityHash128Key.class),
                            anyInt(), anyBoolean());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDisabledPoolingStillReleasesOldHandle(boolean discard) throws Exception {
        PreparedStatementHandle handle = mock(PreparedStatementHandle.class);
        when(handle.getHandle()).thenReturn(42);
        try (SQLServerPreparedStatement statement = prepare("SELECT ?")) {
            setField(statement, "cachedPreparedStatementHandle", handle);
            setField(statement, "prepStmtHandle", 42);
            try (MockedConstruction<CityHash128Key> keys = mockConstruction(CityHash128Key.class)) {
                assertFalse(reuseCachedHandle(statement, !discard, discard));
                verify(handle).removeReference();
                if (discard) {
                    verify(handle).setIsExplicitlyDiscarded();
                }
                assertEquals(0, statement.getPreparedStatementHandle());
                assertEquals(0, keys.constructed().size());
            }
        }
    }

    private static void setField(SQLServerPreparedStatement statement, String name, Object value) throws Exception {
        Field field = SQLServerPreparedStatement.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(statement, value);
    }

    private static boolean reuseCachedHandle(SQLServerPreparedStatement statement, boolean newTypes,
            boolean discard) throws Exception {
        Method method = SQLServerPreparedStatement.class.getDeclaredMethod("reuseCachedHandle", boolean.class,
                boolean.class);
        method.setAccessible(true);
        return (boolean) method.invoke(statement, newTypes, discard);
    }

    @Test
    public void testRepeatedMetadataClosesReplacedStatement() throws SQLException {
        try (SQLServerPreparedStatement statement = prepare("SELECT 1 AS value")) {
            assertSame(metadata, statement.getMetaData());
            verify(first, never()).close();
            assertSame(metadata, statement.getMetaData());
            InOrder order = inOrder(connection, first, second);
            order.verify(connection).createStatement();
            order.verify(first).executeQueryInternal("set fmtonly on SELECT 1 AS value\nset fmtonly off");
            order.verify(first).close();
            order.verify(connection).createStatement();
            order.verify(second).executeQueryInternal("set fmtonly on SELECT 1 AS value\nset fmtonly off");
            verify(second, never()).close();
        }
        verify(second).close();
    }

    @Test
    public void testMetadataRetryClosesFailedStatement() throws SQLException {
        when(first.executeQueryInternal(anyString()))
                .thenThrow(new SQLServerException("Parameter marker failed", null));
        try (SQLServerPreparedStatement statement = prepare("SELECT ? AS value")) {
            assertSame(metadata, statement.getMetaData());
            InOrder order = inOrder(connection, first, second);
            order.verify(connection).createStatement();
            order.verify(first).executeQueryInternal("set fmtonly on SELECT ? AS value\nset fmtonly off");
            order.verify(first).close();
            order.verify(connection).createStatement();
            order.verify(second).executeQueryInternal("set fmtonly on SELECT null AS value\nset fmtonly off");
            verify(second, never()).close();
        }
        verify(second).close();
    }

    @Test
    public void testMetadataRetryAfterStatementCreationFailure() throws SQLException {
        when(connection.createStatement()).thenThrow(new SQLServerException("Statement creation failed", null))
                .thenReturn(second);
        try (SQLServerPreparedStatement statement = prepare("SELECT ? AS value")) {
            assertSame(metadata, statement.getMetaData());
            verify(connection, times(2)).createStatement();
            verify(second).executeQueryInternal("set fmtonly on SELECT null AS value\nset fmtonly off");
            verify(second, never()).close();
        }
        verify(second).close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMetadataTimeoutPropagationAndParentOwnership(boolean retry) throws SQLException {
        SQLTimeoutException timeout = new SQLTimeoutException("Metadata query timed out");
        SQLServerStatement current = retry ? second : first;
        if (retry) {
            when(first.executeQueryInternal(anyString()))
                    .thenThrow(new SQLServerException("Parameter marker failed", null));
        }
        when(current.executeQueryInternal(anyString())).thenThrow(timeout);
        try (SQLServerPreparedStatement statement = prepare("SELECT ? AS value")) {
            assertSame(timeout, assertThrows(SQLTimeoutException.class, statement::getMetaData));
            verify(connection, times(retry ? 2 : 1)).createStatement();
            if (retry) {
                verify(first).close();
            }
            verify(current, never()).close();
        }
        verify(current).close();
    }

    @Test
    public void testMetadataFailedRetryRemainsParentOwned() throws SQLException {
        SQLServerException failure = new SQLServerException("Metadata retry failed", null);
        when(first.executeQueryInternal(anyString()))
                .thenThrow(new SQLServerException("Parameter marker failed", null));
        when(second.executeQueryInternal(anyString())).thenThrow(failure);
        try (SQLServerPreparedStatement statement = prepare("SELECT ? AS value")) {
            assertSame(failure, assertThrows(SQLServerException.class, statement::getMetaData));
            verify(first).close();
            verify(second, never()).close();
        }
        verify(second).close();
    }

    @Test
    public void testMetadataNoResultRemainsParentOwned() throws SQLException {
        when(first.executeQueryInternal(anyString()))
                .thenThrow(new SQLServerException(SQLServerException.getErrString("R_noResultset"), null));
        try (SQLServerPreparedStatement statement = prepare("DECLARE @value INT")) {
            assertNull(statement.getMetaData());
            verify(connection).createStatement();
            verify(first, never()).close();
        }
        verify(first).close();
    }

    private SQLCollation collation(int info) throws Exception {
        TDSReader reader = mock(TDSReader.class);
        when(reader.readInt()).thenReturn(info);
        return new SQLCollation(reader);
    }

    private SQLServerConnection connection(SQLCollation collation, boolean unicode) {
        SQLServerConnection connection = mock(SQLServerConnection.class);
        when(connection.getDatabaseCollation()).thenReturn(collation);
        when(connection.sendStringParametersAsUnicode()).thenReturn(unicode);
        when(connection.isKatmaiOrLater()).thenReturn(true);
        when(connection.getTrustedServerNameAE()).thenReturn("normalization-test");
        when(connection.getResponseBuffering()).thenReturn("adaptive");
        return connection;
    }

    private CryptoMetadata metadata() throws Exception {
        CryptoMetadata metadata = new CryptoMetadata(null, (short) 0, (byte) 2, null, (byte) 1, (byte) 1);
        SQLServerEncryptionAlgorithm algorithm = mock(SQLServerEncryptionAlgorithm.class);
        when(algorithm.encryptData(any(byte[].class))).thenAnswer(invocation -> invocation.getArgument(0));
        metadata.setEncryptionAlgorithm(algorithm);
        return metadata;
    }

    static Stream<Arguments> strings() {
        return Stream.of(Arguments.of(0x0409, "na\u00efve caf\u00e9", "windows-1252"),
                Arguments.of(0x0411, "\u3053\u3093\u306b\u3061\u306f", "windows-31j"),
                Arguments.of(0x04000409, "\u041f\u0440\u0438\u0432\u0435\u0442 \u3053\u3093", "UTF-8"),
                Arguments.of(0x04000409, repeat("a\u00e9", 3500), "UTF-8"),
                Arguments.of(0x0411, repeat("\u3053", 4900), "windows-31j"));
    }

    @ParameterizedTest
    @MethodSource("strings")
    public void testVarcharParameterLengthIsEncodedByteCount(int info, String value, String charset) throws Exception {
        for (boolean unicode : new boolean[] {false, true}) {
            for (JDBCType type : new JDBCType[] {JDBCType.VARCHAR, JDBCType.LONGVARCHAR, JDBCType.CHAR}) {
                SQLServerConnection connection = connection(collation(info), unicode);
                Parameter parameter = new Parameter(true);
                parameter.setValue(type, value, JavaType.STRING, null, null, null, null, connection, false,
                        SQLServerStatementColumnEncryptionSetting.ENABLED, 1, "SELECT ?", null, false);
                assertEquals(value.getBytes(Charset.forName(charset)).length, parameter.getValueLength(),
                        type + ", sendStringParametersAsUnicode=" + unicode);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("strings")
    public void testVarcharPlaintextUsesDatabaseCharset(int info, String value, String charset) throws Exception {
        SQLCollation collation = collation(info);
        SQLServerConnection connection = connection(collation, true);
        for (JDBCType type : new JDBCType[] {JDBCType.VARCHAR, JDBCType.CHAR, JDBCType.LONGVARCHAR}) {
            DTV dtv = new DTV();
            dtv.setValue(collation, JDBCType.NVARCHAR, value, JavaType.STRING, null, null, null, connection, false);
            dtv.cryptoMeta = metadata();
            dtv.setJdbcTypeSetByUser(type, value.getBytes(Charset.forName(charset)).length);
            TDSWriter writer = mock(TDSWriter.class);
            try (SQLServerStatement statement = new SQLServerStatement(connection, ResultSet.TYPE_FORWARD_ONLY,
                    ResultSet.CONCUR_READ_ONLY, SQLServerStatementColumnEncryptionSetting.ENABLED)) {
                dtv.sendByRPC("@p", null, collation, dtv.valueLength, 0, false, writer, statement);
            }
            ArgumentCaptor<byte[]> plaintext = ArgumentCaptor.forClass(byte[].class);
            verify(writer).writeEncryptedRPCByteArray(plaintext.capture());
            assertArrayEquals(value.getBytes(Charset.forName(charset)), plaintext.getValue());
        }
    }

    @ParameterizedTest
    @MethodSource("strings")
    public void testNvarcharPlaintextRemainsUtf16(int info, String value, String charset) throws Exception {
        SQLCollation collation = collation(info);
        SQLServerConnection connection = connection(collation, true);
        DTV dtv = new DTV();
        dtv.setValue(collation, JDBCType.NVARCHAR, value, JavaType.STRING, null, null, null, connection, false);
        dtv.cryptoMeta = metadata();
        dtv.setJdbcTypeSetByUser(JDBCType.NVARCHAR, value.length());
        DTVExecuteOp operation = mock(DTVExecuteOp.class);
        dtv.executeOp(operation);
        ArgumentCaptor<byte[]> plaintext = ArgumentCaptor.forClass(byte[].class);
        verify(operation).execute(any(DTV.class), plaintext.capture());
        assertArrayEquals(value.getBytes(StandardCharsets.UTF_16LE), plaintext.getValue());
    }

    @Test
    public void testNullAndEmptyStringParameterLengths() throws Exception {
        SQLServerConnection connection = connection(collation(0x04000409), true);
        for (String value : new String[] {null, ""}) {
            for (JDBCType type : new JDBCType[] {JDBCType.VARCHAR, JDBCType.LONGVARCHAR, JDBCType.NVARCHAR}) {
                Parameter parameter = new Parameter(true);
                parameter.setValue(type, value, JavaType.STRING, null, null, null, null, connection, false,
                        SQLServerStatementColumnEncryptionSetting.ENABLED, 1, "SELECT ?", null, false);
                assertEquals(0, parameter.getValueLength());
            }
        }
    }

    static Stream<Arguments> decimals() {
        return Stream
                .of("12345678.91", "-12345678.91", "0.00", "99999999999999999999999999999999999999",
                        "-99999999999999999999999999999999999999")
                .flatMap(value -> Stream.of(Arguments.of(JDBCType.DECIMAL, value),
                        Arguments.of(JDBCType.NUMERIC, value)));
    }

    @ParameterizedTest
    @MethodSource("decimals")
    public void testDecimalPlaintextHasSignAndSixteenMagnitudeBytes(JDBCType type, String value) throws Exception {
        SQLServerConnection connection = connection(collation(0x0409), true);
        BigDecimal decimal = new BigDecimal(value);
        DTV dtv = new DTV();
        dtv.setValue(connection.getDatabaseCollation(), type, decimal, JavaType.BIGDECIMAL, null, null, decimal.scale(),
                connection, false);
        dtv.cryptoMeta = metadata();
        dtv.setJdbcTypeSetByUser(type, 38);
        DTVExecuteOp operation = mock(DTVExecuteOp.class);
        dtv.executeOp(operation);
        ArgumentCaptor<byte[]> plaintext = ArgumentCaptor.forClass(byte[].class);
        verify(operation).execute(any(DTV.class), plaintext.capture());
        byte[] expected = new byte[17];
        expected[0] = (byte) (decimal.signum() < 0 ? 0 : 1);
        BigInteger magnitude = decimal.unscaledValue().abs();
        for (int i = 1; i < expected.length; i++) {
            expected[i] = magnitude.byteValue();
            magnitude = magnitude.shiftRight(8);
        }
        assertArrayEquals(expected, plaintext.getValue());
    }

    static Stream<Arguments> midnightCases() {
        Stream.Builder<Arguments> cases = Stream.builder();
        for (int scale = 0; scale <= 7; scale++) {
            for (SSType type : new SSType[] {SSType.DATETIME2, SSType.DATETIMEOFFSET, SSType.TIME}) {
                for (String date : new String[] {"2024-02-28", "2024-12-31", "9999-12-31"}) {
                    cases.add(Arguments.of(type, scale, date, 999999999));
                    if (scale <= 2) {
                        cases.add(Arguments.of(type, scale, date, 999000000));
                    }
                }
            }
        }
        return cases.build();
    }

    @ParameterizedTest
    @MethodSource("midnightCases")
    public void testTemporalMidnightRounding(SSType type, int scale, String date, int nanos) throws Exception {
        SQLServerConnection connection = connection(collation(0x0409), true);
        TDSWriter writer = new TDSWriter(null, connection);
        writer.setCryptoMetaData(metadata());
        LocalDate inputDate = LocalDate.parse(date);
        GregorianCalendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
        calendar.clear();
        calendar.set(inputDate.getYear(), inputDate.getMonthValue() - 1, inputDate.getDayOfMonth(), 23, 59, 59);
        short offset = 330;
        byte[] actual = writer.writeEncryptedScaledTemporal(calendar, nanos, scale, type, offset, null);
        boolean truncate = SSType.TIME == type || inputDate.getYear() == 9999;
        LocalDate expectedDate = truncate ? inputDate : inputDate.plusDays(1);
        long quantum = (long) Math.pow(10, 7 - scale);
        long expectedTime = truncate ? 864000000000L - quantum : 0;
        byte[] expected = new byte[SSType.TIME == type ? 5 : SSType.DATETIME2 == type ? 8 : 10];
        putLittleEndian(expected, 0, expectedTime, 5);
        if (SSType.TIME != type) {
            putLittleEndian(expected, 5, ChronoUnit.DAYS.between(LocalDate.of(1, 1, 1), expectedDate), 3);
            assertEquals(expectedDate.getYear(), calendar.get(Calendar.YEAR));
        }
        if (SSType.DATETIMEOFFSET == type) {
            putLittleEndian(expected, 8, offset, 2);
        }
        assertArrayEquals(expected, actual);
    }

    private void putLittleEndian(byte[] bytes, int start, long value, int length) {
        for (int i = 0; i < length; i++) {
            bytes[start + i] = (byte) (value >> (i * 8));
        }
    }

    private static String repeat(String value, int count) {
        StringBuilder builder = new StringBuilder(value.length() * count);
        for (int i = 0; i < count; i++) {
            builder.append(value);
        }
        return builder.toString();
    }
}
