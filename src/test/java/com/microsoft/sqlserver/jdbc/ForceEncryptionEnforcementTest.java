/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Properties;

import org.junit.jupiter.api.Test;

import mssql.googlecode.concurrentlinkedhashmap.ConcurrentLinkedHashMap;
import mssql.googlecode.concurrentlinkedhashmap.ConcurrentLinkedHashMap.Builder;


/**
 * Unit tests for Force Encryption enforcement on Always Encrypted parameters. A parameter set with forceEncrypt=true
 * must never be sent in plaintext, whatever parameter encryption metadata the server returns. No SQL Server is needed.
 */
public class ForceEncryptionEnforcementTest {

    private static final String SQL = "INSERT INTO t (a, b) VALUES (@P0, @P1)";

    private static ArrayList<String> names(String... names) {
        return new ArrayList<>(Arrays.asList(names));
    }

    private static Parameter forcedParameter() {
        Parameter param = new Parameter(true);
        param.setForceEncryption(true);
        return param;
    }

    @Test
    public void cloneForBatchKeepsForceEncryption() {
        assertTrue(forcedParameter().cloneForBatch().getForceEncryption());
        assertFalse(new Parameter(true).cloneForBatch().getForceEncryption());
    }

    @Test
    public void describedParametersMustBeKnownUniqueAndComplete() throws SQLServerException {
        ArrayList<String> parameterNames = names("@P0", "@P1");

        boolean[] received = new boolean[2];
        ParameterEncryptionMetadataValidator.recordDescribedParameter("@P0", parameterNames, received, SQL);
        assertThrows(SQLServerException.class,
                () -> ParameterEncryptionMetadataValidator.recordDescribedParameter("@P0", parameterNames, received,
                        SQL),
                "a duplicate row must be rejected");
        assertThrows(SQLServerException.class,
                () -> ParameterEncryptionMetadataValidator.checkAllParametersDescribed(received, SQL),
                "a parameter without a row must be rejected");
        assertThrows(SQLServerException.class,
                () -> ParameterEncryptionMetadataValidator.recordDescribedParameter("@P9", parameterNames, received,
                        SQL),
                "a row for an unknown parameter must be rejected");

        ParameterEncryptionMetadataValidator.recordDescribedParameter("@P1", parameterNames, received, SQL);
        assertDoesNotThrow(() -> ParameterEncryptionMetadataValidator.checkAllParametersDescribed(received, SQL));
    }

    @Test
    public void sendParamsByRpcRejectsForcedParameterWithoutEncryptionMetadata() throws SQLServerException {
        SQLServerPreparedStatement stmt = mock(SQLServerPreparedStatement.class);
        doCallRealMethod().when(stmt).sendParamsByRPC(any(), any());

        // The check runs before anything is written, so no writer is needed.
        Parameter[] params = {new Parameter(true), forcedParameter()};
        assertThrows(SQLServerException.class, () -> stmt.sendParamsByRPC(null, params));
    }

    /**
     * ATTACK 2 and 3: the server leaves out the row of the forced parameter in the enclave path, or replaces it with a
     * duplicate of another parameter's row. Both must be rejected, and nothing must be cached.
     */
    @Test
    public void processSdpeRejectsMissingOrDuplicateRows() throws Exception {
        assertThrows(SQLServerException.class, () -> runProcessSdpe("@P0"), "row of @P1 left out");
        assertThrows(SQLServerException.class, () -> runProcessSdpe("@P0", "@P0"), "row of @P1 replaced by @P0");
        assertThrows(SQLServerException.class, () -> runProcessSdpe(), "no rows");
    }

    private static void runProcessSdpe(String... rowNames) throws Exception {
        SQLServerConnection conn = mock(SQLServerConnection.class);
        when(conn.getServerColumnEncryptionVersion()).thenReturn(ColumnEncryptionVersion.AE_V2);
        SQLServerStatement sqlStmt = mock(SQLServerStatement.class);
        SQLServerPreparedStatement prepStmt = mock(SQLServerPreparedStatement.class);

        ResultSet rs1 = mock(ResultSet.class);
        when(rs1.next()).thenReturn(false);

        ResultSet rs2 = mock(ResultSet.class);
        Boolean[] next = new Boolean[rowNames.length + 1];
        Arrays.fill(next, Boolean.TRUE);
        next[rowNames.length] = Boolean.FALSE;
        when(rs2.next()).thenReturn(next[0], Arrays.copyOfRange(next, 1, next.length));
        if (rowNames.length > 0) {
            when(rs2.getString(DescribeParameterEncryptionResultSet2.PARAMETERNAME.value())).thenReturn(rowNames[0],
                    Arrays.copyOfRange(rowNames, 1, rowNames.length));
        }
        when(rs2.getInt(DescribeParameterEncryptionResultSet2.COLUMNENCRYPTIONTYPE.value()))
                .thenReturn((int) SQLServerEncryptionType.PLAINTEXT.value);
        when(prepStmt.getMoreResults()).thenReturn(true);
        when(prepStmt.getResultSet()).thenReturn(rs2);

        Parameter[] params = {new Parameter(true), forcedParameter()};
        new SQLServerNoneEnclaveProvider().processSDPEv1(SQL, "@P0 int, @P1 nvarchar(11)", params,
                names("@P0", "@P1"), conn, sqlStmt, prepStmt, rs1, new ArrayList<>());
    }

    /** ATTACK 4: a batch with a forced parameter must not use bulk copy, which ignores Force Encryption. */
    @Test
    public void batchWithForcedParameterIsDetected() {
        ArrayList<Parameter[]> batch = new ArrayList<>();
        batch.add(new Parameter[] {new Parameter(true), new Parameter(true)});
        assertFalse(ParameterEncryptionMetadataValidator.hasForcedParameter(batch));
        batch.add(new Parameter[] {new Parameter(true), forcedParameter()});
        assertTrue(ParameterEncryptionMetadataValidator.hasForcedParameter(batch));
        assertFalse(ParameterEncryptionMetadataValidator.hasForcedParameter(null));
    }

    /**
     * Direct execution: a parameter with Force Encryption set, or with encryption metadata, must not be inlined as a
     * plaintext literal. It is rejected before anything is sent, so the statement falls back to RPC.
     */
    @Test
    public void directSqlRejectsAlwaysEncryptedParameters() throws SQLServerException {
        SQLServerPreparedStatement stmt = mock(SQLServerPreparedStatement.class);
        doCallRealMethod().when(stmt).replaceParameterMarkersWithValues(any(), any(), any(), anyBoolean());
        String sql = "INSERT INTO t (a, b) VALUES (?, ?)";
        int[] positions = {sql.indexOf('?'), sql.lastIndexOf('?')};

        SQLServerException e = assertThrows(SQLServerException.class, () -> stmt.replaceParameterMarkersWithValues(
                sql, positions, new Parameter[] {new Parameter(true), forcedParameter()}, false));
        assertTrue(e.getMessage().contains("Parameter number 2 of type Always Encrypted"), e.getMessage());

        Parameter encrypted = new Parameter(true);
        encrypted.cryptoMeta = mock(CryptoMetadata.class);
        e = assertThrows(SQLServerException.class, () -> stmt.replaceParameterMarkersWithValues(sql, positions,
                new Parameter[] {new Parameter(true), encrypted}, false));
        assertTrue(e.getMessage().contains("Parameter number 2 of type Always Encrypted"), e.getMessage());
    }

    private static SQLServerConnection connectionTo(String server) {
        SQLServerConnection conn = mock(SQLServerConnection.class);
        when(conn.getServerName()).thenReturn(server);
        conn.activeConnectionProperties = new Properties();
        conn.activeConnectionProperties.setProperty(SQLServerDriverStringProperty.DATABASE_NAME.toString(), "Clinic");
        return conn;
    }

    @Test
    public void cacheKeyIncludesServer() {
        assertNotEquals(ParameterMetaDataCache.getCacheLookupKeys(connectionTo("serverA"), SQL).getKey(),
                ParameterMetaDataCache.getCacheLookupKeys(connectionTo("serverB"), SQL).getKey());
    }

    /**
     * ATTACK 3 with AE v3: a cached entry that has no metadata for a forced parameter must be a cache miss, so that the
     * metadata is requested again and validated.
     */
    @Test
    public void cacheEntryWithoutForcedParameterIsMiss() throws SQLServerException {
        SQLServerConnection conn = connectionTo("cacheTestServer");
        String sql = SQL + " /* cacheEntryWithoutForcedParameterIsMiss */";
        String key = ParameterMetaDataCache.getCacheLookupKeys(conn, sql).getKey();

        // An entry that describes neither parameter, so both are treated as plaintext.
        ConcurrentLinkedHashMap<String, CryptoMetadata> emptyEntry = new Builder<String, CryptoMetadata>()
                .maximumWeightedCapacity(2).build();
        ParameterMetaDataCache.cache.addParamEntry(key, emptyEntry);
        try {
            Parameter[] plainParams = {new Parameter(true), new Parameter(true)};
            assertTrue(ParameterMetaDataCache.getQueryMetadata(plainParams, names("@P0", "@P1"), conn, null, sql));

            Parameter[] params = {new Parameter(true), forcedParameter()};
            assertFalse(ParameterMetaDataCache.getQueryMetadata(params, names("@P0", "@P1"), conn, null, sql));
            assertNull(params[1].cryptoMeta);
        } finally {
            ParameterMetaDataCache.cache.removeParamEntry(key);
        }
    }
}
