/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.lang.reflect.Field;
import java.sql.BatchUpdateException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Exercises public JDBC boundaries without opening a socket or executing SQL. */
class StatementInvocationTelemetryTest {
    private final PerformanceLogLifecycleTest.Collector collector = new PerformanceLogLifecycleTest.Collector();
    private StubConnection connection;

    @BeforeEach
    void setup() throws Exception {
        connection = new StubConnection();
        Field state = SQLServerConnection.class.getDeclaredField("state");
        state.setAccessible(true);
        for (Object value : state.getType().getEnumConstants()) {
            if ("OPENED".equals(value.toString())) {
                state.set(connection, value);
            }
        }
        set(SQLServerConnection.class, connection, "responseBuffering", "adaptive");
        set(SQLServerConnection.class, connection, "columnEncryptionSetting", "Disabled");
        collector.nanos = true;
        PerformanceLog.registerCallback(collector);
    }

    @AfterEach
    void cleanup() {
        PerformanceLog.unregisterCallback();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4})
    void updateCountOverflowFailsThePublicInvocationNotTheSuccessfulAttempt(int variant) throws Exception {
        for (long count : new long[] {(long) Integer.MAX_VALUE + 1, (long) Integer.MIN_VALUE - 1}) {
            collector.ends.clear();
            connection.updateCount = count;
            SQLServerStatement statement = updateStatement(variant);
            SQLServerException failure = assertThrows(SQLServerException.class, () -> executeUpdate(statement, variant));
            assertEquals(SQLServerException.getErrString("R_updateCountOutofRange"), failure.getMessage());
            assertUpdateInvocation(statement, "failure", failure);
            PerformanceLogEvent root = ends(PerformanceActivity.STATEMENT_INVOCATION).get(0);
            assertEquals("result_contract", root.getAttributes().get("mssql.error.category"));
            assertEquals("jdbc:R_updateCountOutofRange", root.getErrorAttributes().get("mssql.error.code"));
            assertEquals("success", ends(PerformanceActivity.STATEMENT_ATTEMPT).get(0).getAttributes()
                    .get("mssql.statement.attempt_outcome"));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4})
    void publicUpdateSuccessPreservesIntBoundariesAndStatementReuse(int variant) throws Exception {
        SQLServerStatement statement = updateStatement(variant);
        for (long count : new long[] {Integer.MIN_VALUE, -1, 0, Integer.MAX_VALUE}) {
            collector.ends.clear();
            connection.updateCount = count;
            assertEquals((int) count, executeUpdate(statement, variant));
            assertUpdateInvocation(statement, "success", null);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4})
    void publicUpdatePreservesExecutionFailure(int variant) throws Exception {
        SQLServerStatement statement = updateStatement(variant);
        connection.updateCount = 0L;
        connection.executionFailure = new SQLServerException("SECRET execution failure", null);
        SQLServerException failure = assertThrows(SQLServerException.class, () -> executeUpdate(statement, variant));
        assertSame(connection.executionFailure, failure);
        assertUpdateInvocation(statement, "failure", failure);
        assertEquals("failure", ends(PerformanceActivity.STATEMENT_ATTEMPT).get(0).getAttributes()
                .get("mssql.statement.attempt_outcome"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4})
    void largeUpdateUsesItsPublicApiNameAndKeepsLongCounts(int variant) throws Exception {
        SQLServerStatement statement = updateStatement(variant);
        String sql = "UPDATE test SET x = 1";
        long count = (long) Integer.MAX_VALUE + 1;
        connection.updateCount = count;
        long result;
        switch (variant) {
            case 0:
                result = statement.executeLargeUpdate(sql);
                break;
            case 1:
                result = statement.executeLargeUpdate(sql, Statement.RETURN_GENERATED_KEYS);
                break;
            case 2:
                result = statement.executeLargeUpdate(sql, new int[] {1});
                break;
            case 3:
                result = statement.executeLargeUpdate(sql, new String[] {"x"});
                break;
            default:
                result = ((SQLServerPreparedStatement) statement).executeLargeUpdate();
                break;
        }
        assertEquals(count, result);
        List<PerformanceLogEvent> roots = ends(PerformanceActivity.STATEMENT_INVOCATION);
        assertEquals(1, roots.size());
        assertEquals("execute_large_update", roots.get(0).getAttributes().get("mssql.statement.api"));
        assertEquals(1L, roots.get(0).getAttributes().get("mssql.statement.attempt_count"));
    }

    private SQLServerStatement updateStatement(int variant) throws Exception {
        return variant == 4 ? prepared()
                            : new SQLServerStatement(connection, ResultSet.TYPE_FORWARD_ONLY,
                                    ResultSet.CONCUR_READ_ONLY, SQLServerStatementColumnEncryptionSetting.USE_CONNECTION_SETTING);
    }

    private int executeUpdate(SQLServerStatement statement, int variant) throws SQLException {
        String sql = "UPDATE test SET x = 1";
        switch (variant) {
            case 0:
                return statement.executeUpdate(sql);
            case 1:
                return statement.executeUpdate(sql, Statement.RETURN_GENERATED_KEYS);
            case 2:
                return statement.executeUpdate(sql, new int[] {1});
            case 3:
                return statement.executeUpdate(sql, new String[] {"x"});
            default:
                return ((SQLServerPreparedStatement) statement).executeUpdate();
        }
    }

    private void assertUpdateInvocation(SQLServerStatement statement, String outcome, Exception failure) {
        List<PerformanceLogEvent> roots = ends(PerformanceActivity.STATEMENT_INVOCATION);
        assertEquals(1, roots.size());
        PerformanceLogEvent root = roots.get(0);
        assertEquals(outcome, root.getAttributes().get("mssql.statement.outcome"));
        assertSame(failure, root.getException());
        assertEquals("execute_update", root.getAttributes().get("mssql.statement.api"));
        assertEquals(1L, root.getAttributes().get("mssql.statement.attempt_count"));
        assertEquals(0L, root.getAttributes().get("mssql.statement.retry_count"));
        List<PerformanceLogEvent> attempts = ends(PerformanceActivity.STATEMENT_ATTEMPT);
        assertEquals(1, attempts.size());
        assertEquals(root.getScopeId(), attempts.get(0).getParentScopeId());
        assertSame(root, collector.ends.get(collector.ends.size() - 1));
        assertNull(StatementPerformanceState.current(statement));
    }

    @Test
    void preparedBatchFailureIsThePublicInvocationOutcome() throws Exception {
        for (boolean large : new boolean[] {false, true}) {
            collector.ends.clear();
            SQLServerPreparedStatement statement = prepared();
            statement.batchParamValues = new ArrayList<>();
            statement.batchParamValues.add(new Parameter[0]);
            if (large) {
                assertThrows(BatchUpdateException.class, statement::executeLargeBatch);
            } else {
                assertThrows(BatchUpdateException.class, statement::executeBatch);
            }
            List<PerformanceLogEvent> roots = ends(PerformanceActivity.STATEMENT_INVOCATION);
            assertEquals(1, roots.size());
            PerformanceLogEvent root = roots.get(0);
            assertEquals("failure", root.getAttributes().get("mssql.statement.outcome"));
            assertEquals(large ? "execute_large_batch" : "execute_batch", root.getAttributes().get("mssql.statement.api"));
            assertEquals(1L, root.getAttributes().get("mssql.statement.attempt_count"));
            assertTrue(root.getException() instanceof BatchUpdateException);
            assertNull(StatementPerformanceState.current(statement));
        }
    }

    @Test
    void unsetParameterFailsRequestBuildWithAuditedResourceKey() throws Exception {
        connection.realCommand = true;
        SQLServerPreparedStatement statement = new SQLServerPreparedStatement(connection, "SELECT ?",
                ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,
                SQLServerStatementColumnEncryptionSetting.USE_CONNECTION_SETTING);
        SQLServerException failure = assertThrows(SQLServerException.class, statement::executeQuery);
        PerformanceLogEvent build = ends(PerformanceActivity.STATEMENT_REQUEST_BUILD).get(0);
        assertSame(failure, build.getException());
        assertEquals("parameter_validation", build.getAttributes().get("mssql.error.category"));
        assertEquals("jdbc:R_valueNotSetForParameter", build.getErrorAttributes().get("mssql.error.code"));
        assertEquals("request_build", ends(PerformanceActivity.STATEMENT_INVOCATION).get(0).getFailurePhase());
        assertNull(StatementPerformanceState.current(statement));
    }

    @Test
    void statementSubActivitiesKeepMetadataForLifecycleButNotLegacyCallbacks() throws Exception {
        String sql = "INSERT INTO test VALUES (1)";
        List<List<?>> lifecycleContext = new ArrayList<>();
        List<List<?>> legacyContext = new ArrayList<>();
        connection.activeConnectionProperties.setProperty("applicationName", "statement-app");
        PerformanceLog.unregisterCallback();
        PerformanceLog.registerCallback(new PerformanceLogLifecycleTest.Collector() {
            @Override
            public void publish(PerformanceLogEvent event) {
                if (event.getActivity() == PerformanceActivity.STATEMENT_REQUEST_BUILD
                        || event.getActivity() == PerformanceActivity.STATEMENT_FIRST_SERVER_RESPONSE) {
                    lifecycleContext.add(Arrays.asList(event.getActivity(), event.getType(), getCurrentUserSql(),
                            getCurrentStatementType(), getCurrentApplicationName()));
                }
            }

            @Override
            public void publish(PerformanceActivity activity, int connectionId, int statementId, long duration,
                    Exception exception) {
                if (activity == PerformanceActivity.STATEMENT_REQUEST_BUILD
                        || activity == PerformanceActivity.STATEMENT_FIRST_SERVER_RESPONSE) {
                    legacyContext.add(Arrays.asList(activity, getCurrentUserSql(), getCurrentStatementType(),
                            getCurrentApplicationName()));
                }
            }
        });
        connection.realCommand = true;
        connection.responseFailure = new SQLServerException("test response failure", null);
        assertThrows(SQLServerException.class, prepared()::execute);
        List<List<?>> expectedLifecycle = new ArrayList<>();
        List<List<?>> expectedLegacy = new ArrayList<>();
        for (PerformanceActivity activity : Arrays.asList(PerformanceActivity.STATEMENT_REQUEST_BUILD,
                PerformanceActivity.STATEMENT_FIRST_SERVER_RESPONSE)) {
            for (PerformanceLogEvent.Type type : PerformanceLogEvent.Type.values()) {
                expectedLifecycle
                        .add(Arrays.asList(activity, type, sql, StatementType.PREPARED_STATEMENT, "statement-app"));
            }
            expectedLegacy.add(Arrays.asList(activity, null, null, "statement-app"));
        }
        assertEquals(expectedLifecycle, lifecycleContext);
        assertEquals(expectedLegacy, legacyContext);
        assertNull(PerformanceLog.currentApplicationName.get());
        assertNull(PerformanceLog.currentUserSql.get());
        assertNull(PerformanceLog.currentStatementType.get());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4, 5, 6})
    void firstResponseFailureIsRecordedBeforeItsEndAcrossExecutionPaths(int variant) throws Exception {
        connection.realCommand = true;
        connection.responseFailure = new SQLServerException("SECRET", null, 0, new java.net.SocketTimeoutException());
        int type = variant == 1 || variant == 3 ? ResultSet.TYPE_SCROLL_INSENSITIVE : ResultSet.TYPE_FORWARD_ONLY;
        if (variant == 6) {
            set(SQLServerConnection.class, connection, "prepareMethod", "none");
        }
        SQLServerStatement statement = variant == 2 || variant == 3 || variant == 5 || variant == 6
            ? new SQLServerPreparedStatement(connection, variant >= 4 ? "UPDATE test SET x = 1" : "SELECT 1", type, ResultSet.CONCUR_READ_ONLY,
                        SQLServerStatementColumnEncryptionSetting.USE_CONNECTION_SETTING)
                : new SQLServerStatement(connection, type, ResultSet.CONCUR_READ_ONLY,
                        SQLServerStatementColumnEncryptionSetting.USE_CONNECTION_SETTING);
        assertThrows(SQLException.class, () -> {
            if (variant >= 4) {
                if (statement instanceof SQLServerPreparedStatement) {
                    ((SQLServerPreparedStatement) statement).addBatch();
                } else {
                    statement.addBatch("SELECT 1");
                }
                statement.executeBatch();
            } else if (statement instanceof SQLServerPreparedStatement) {
                ((SQLServerPreparedStatement) statement).executeQuery();
            } else {
                statement.executeQuery("SELECT 1");
            }
        });
        PerformanceLogEvent response = ends(PerformanceActivity.STATEMENT_FIRST_SERVER_RESPONSE).get(0);
        assertSame(connection.responseFailure, response.getException());
        assertEquals("timeout", response.getAttributes().get("mssql.error.category"));
        assertEquals("first_response", ends(PerformanceActivity.STATEMENT_INVOCATION).get(0).getFailurePhase());
        assertEquals(1, collector.ends.stream().filter(event -> !event.getErrorAttributes().isEmpty()).count());
        assertNull(StatementPerformanceState.current(statement));
    }

    @Test
    void cursorRpcLabelsFollowTheActualBuilderFlags() throws Exception {
        SQLServerPreparedStatement statement = prepared();
        statement.expectCursorOutParams = true;
        set(SQLServerPreparedStatement.class, statement, "expectPrepStmtHandle", true);
        assertEquals("cursor_prepexec", statement.statementProtocolOperation(PerformanceActivity.STATEMENT_EXECUTE));
        set(SQLServerPreparedStatement.class, statement, "expectPrepStmtHandle", false);
        assertEquals("cursor_execute", statement.statementProtocolOperation(PerformanceActivity.STATEMENT_EXECUTE));
    }

    @Test
    void structuredCancellationHasCanceledOutcomeButTimeoutTakesPrecedence() throws Exception {
        SQLServerPreparedStatement statement = prepared();
        SQLServerException cancellation = new SQLServerException("SECRET", "HY008", 0, null);
        try (PerformanceLog.Scope root = PerformanceLog.createStatementInvocationScope(statement, statement.userSQL)) {
            PerformanceLog.createStatementAttemptScope(statement, statement.userSQL);
            PerformanceLog.completeStatementAttempt(statement, cancellation);
            root.setException(cancellation);
        }
        assertEquals("canceled", ends(PerformanceActivity.STATEMENT_ATTEMPT).get(0).getAttributes()
                .get("mssql.statement.attempt_outcome"));
        assertEquals("canceled", ends(PerformanceActivity.STATEMENT_INVOCATION).get(0).getAttributes()
                .get("mssql.statement.outcome"));
        SQLServerException timeout = new SQLServerException("SECRET", "HY008", 0, new java.net.SocketTimeoutException());
        assertEquals("timeout", StatementTelemetryError.classify(timeout, "first_response", null).category);
        assertEquals("unknown", StatementTelemetryError.classify(new SQLException("SECRET", "HY000"), "attempt", null).category);
    }

    @Test
    void enclaveRetryPreservesTheFailedRequestBuild() throws Exception {
        connection.realCommand = true;
        connection.enclaveRetry = true;
        connection.buildFailure = new SQLServerException("SECRET build", null);
        connection.responseFailure = new SQLServerException("SECRET terminal", null);
        SQLServerPreparedStatement statement = prepared();
        assertSame(connection.responseFailure, assertThrows(SQLServerException.class, statement::execute));
        List<PerformanceLogEvent> builds = ends(PerformanceActivity.STATEMENT_REQUEST_BUILD);
        assertEquals(2, builds.size());
        assertSame(connection.buildFailure, builds.get(0).getException());
        assertEquals("request_build", builds.get(0).getFailurePhase());
        assertNull(builds.get(1).getException());
        assertActualRetry("enclave_retry");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void invalidCachedHandleRetryCreatesTwoActualAttempts(int variant) throws Exception {
        connection.realCommand = true;
        connection.pooling = true;
        connection.firstResponseFailure = new SQLServerException("SECRET handle", "S0001", 8179, null);
        connection.responseFailure = new SQLServerException("SECRET terminal", null);
        SQLServerPreparedStatement statement = prepared();
        set(SQLServerPreparedStatement.class, statement, "preparedTypeDefinitions", "");
        set(SQLServerPreparedStatement.class, statement, "prepStmtHandle", 42);
        if (variant == 0) {
            assertSame(connection.responseFailure, assertThrows(SQLServerException.class, statement::execute));
        } else {
            statement.addBatch();
            // A failure starting the response propagates directly; only per-item result errors become batch errors.
            SQLServerException failure = variant == 1
                    ? assertThrows(SQLServerException.class, statement::executeBatch)
                    : assertThrows(SQLServerException.class, statement::executeLargeBatch);
            assertSame(connection.responseFailure, failure);
        }
        assertEquals(2, ends(PerformanceActivity.STATEMENT_FIRST_SERVER_RESPONSE).size());
        assertActualRetry("invalid_handle_retry");
        assertNull(StatementPerformanceState.current(statement));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void invalidCachedHandleRetryFromBatchResultsPreservesBatchFailure(boolean large) throws Exception {
        connection.realCommand = true;
        connection.pooling = true;
        connection.failInResults = true;
        connection.firstResponseFailure = new SQLServerException("SECRET handle", "S0001", 8179, null);
        connection.responseFailure = new SQLServerException("SECRET terminal", null);
        SQLServerPreparedStatement statement = prepared();
        set(SQLServerPreparedStatement.class, statement, "preparedTypeDefinitions", "");
        set(SQLServerPreparedStatement.class, statement, "prepStmtHandle", 42);
        statement.addBatch();
        BatchUpdateException failure = large ? assertThrows(BatchUpdateException.class, statement::executeLargeBatch)
                                            : assertThrows(BatchUpdateException.class, statement::executeBatch);
        assertArrayEquals(new long[] {Statement.EXECUTE_FAILED}, failure.getLargeUpdateCounts());
        assertEquals(connection.responseFailure.getMessage(), failure.getMessage());
        assertActualRetry("invalid_handle_retry", "server_call");
        assertNull(StatementPerformanceState.current(statement));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preparedBatchPublishesOneLegacySampleAndRetainsFailureAcrossFlushes(boolean large) throws Exception {
        connection.realCommand = true;
        SQLServerPreparedStatement statement = spy(prepared());
        SQLServerException itemError = new SQLServerException("failed batch item", "HY000", 50000, null);
        long[] lastResultNanos = {0};
        doThrow(itemError).doAnswer(invocation -> {
            statement.updateCount = 1;
            lastResultNanos[0] = System.nanoTime();
            return true;
        }).when(statement).getNextResult(true);
        doNothing().when(statement).processBatch();
        statement.addBatch();
        statement.addBatch();

        BatchUpdateException failure = large ? assertThrows(BatchUpdateException.class, statement::executeLargeBatch)
                                             : assertThrows(BatchUpdateException.class, statement::executeBatch);
        assertArrayEquals(new long[] {Statement.EXECUTE_FAILED, 1}, failure.getLargeUpdateCounts());
        assertEquals(itemError.getMessage(), failure.getMessage());
        List<PerformanceLogEvent> calls = new ArrayList<>();
        for (PerformanceLogEvent event : collector.ends) {
            if ("server_call".equals(event.getPhase())) {
                calls.add(event);
            }
        }
        assertEquals(2, calls.size());
        assertSame(itemError, calls.get(0).getException());
        assertNull(calls.get(1).getException());
        assertEquals(1, collector.published.stream().filter(a -> a == PerformanceActivity.STATEMENT_EXECUTE).count());
        assertTrue(
                collector.order.indexOf("publish:STATEMENT_EXECUTE") > collector.order.lastIndexOf("end:server_call"));
        assertNotEquals(0, connection.firstRequestNanos);
        assertTrue(lastResultNanos[0] - connection.firstRequestNanos >= 0);
        assertTrue(collector.duration >= lastResultNanos[0] - connection.firstRequestNanos,
                "The legacy duration must cover request construction and both server calls");
        PerformanceLogEvent attempt = ends(PerformanceActivity.STATEMENT_ATTEMPT).get(0);
        PerformanceLogEvent root = ends(PerformanceActivity.STATEMENT_INVOCATION).get(0);
        assertSame(itemError, attempt.getException());
        assertSame(itemError, root.getException());
        assertEquals("server_call", root.getFailurePhase());
        assertEquals(1, collector.ends.stream().filter(event -> !event.getErrorAttributes().isEmpty()).count());
    }

    @Test
    void unrelatedBatchWrapperDoesNotClaimRecoveredSiblingFailure() throws Exception {
        SQLServerPreparedStatement statement = prepared();
        BatchUpdateException wrapper = new BatchUpdateException("unrelated", new int[0]);
        try (PerformanceLog.Scope root = PerformanceLog.createStatementInvocationScope(statement, statement.userSQL);
                PerformanceLog.Scope attempt = PerformanceLog.createStatementAttemptScope(statement,
                        statement.userSQL)) {
            try (PerformanceLog.Scope call = call(statement)) {
                call.setException(new SQLServerException("recovered", null));
            }
            attempt.setException(wrapper);
            root.setException(wrapper);
        }
        assertSame(wrapper, ends(PerformanceActivity.STATEMENT_ATTEMPT).get(0).getException());
        assertSame(wrapper, ends(PerformanceActivity.STATEMENT_INVOCATION).get(0).getException());
    }

    @Test
    void unrelatedFailureDoesNotReadSqlExceptionChain() throws Exception {
        SQLServerPreparedStatement statement = prepared();
        SQLServerException terminal = new SQLServerException("terminal", null);
        SQLServerStatement resultSource = mock(SQLServerStatement.class);
        when(resultSource.getUpdateCount()).thenReturn(-1);
        terminal.setSourceStatement(resultSource);
        try (PerformanceLog.Scope root = PerformanceLog.createStatementInvocationScope(statement, statement.userSQL);
                PerformanceLog.Scope attempt = PerformanceLog.createStatementAttemptScope(statement,
                        statement.userSQL)) {
            try (PerformanceLog.Scope call = call(statement)) {
                call.setException(new SQLException("earlier"));
            }
            attempt.setException(terminal);
            root.setException(terminal);
        }
        verify(resultSource, never()).getMoreResults();
        assertSame(terminal, ends(PerformanceActivity.STATEMENT_INVOCATION).get(0).getException());
    }

    @Test
    void cyclicCauseChainDoesNotClaimUnrelatedFailure() throws Exception {
        SQLServerPreparedStatement statement = prepared();
        SQLException terminal = new SQLException("first") {
            private static final long serialVersionUID = 1L;
            private int reads;

            @Override
            public synchronized Throwable getCause() {
                assertTrue(++reads < 64, "Telemetry must bound cause traversal");
                return super.getCause();
            }
        };
        terminal.initCause(new SQLException("second", terminal));
        try (PerformanceLog.Scope root = PerformanceLog.createStatementInvocationScope(statement, statement.userSQL)) {
            try (PerformanceLog.Scope call = call(statement)) {
                call.setException(new SQLException("earlier"));
            }
            root.setException(terminal);
        }
        assertSame(terminal, ends(PerformanceActivity.STATEMENT_INVOCATION).get(0).getException());
    }

    private void assertActualRetry(String reason) {
        assertActualRetry(reason, "first_response");
    }

    private void assertActualRetry(String reason, String phase) {
        List<PerformanceLogEvent> attempts = ends(PerformanceActivity.STATEMENT_ATTEMPT);
        assertEquals(2, attempts.size());
        assertEquals("initial", attempts.get(0).getAttributes().get("mssql.statement.attempt_reason"));
        assertEquals(reason, attempts.get(1).getAttributes().get("mssql.statement.attempt_reason"));
        assertEquals("failure", attempts.get(0).getAttributes().get("mssql.statement.attempt_outcome"));
        assertEquals("failure", attempts.get(1).getAttributes().get("mssql.statement.attempt_outcome"));
        List<PerformanceLogEvent> roots = ends(PerformanceActivity.STATEMENT_INVOCATION);
        assertEquals(1, roots.size());
        PerformanceLogEvent root = roots.get(0);
        assertSame(connection.responseFailure, root.getException());
        assertEquals(2L, root.getAttributes().get("mssql.statement.attempt_count"));
        assertEquals(1L, root.getAttributes().get("mssql.statement.retry_count"));
        assertEquals(phase, root.getFailurePhase());
        for (PerformanceLogEvent attempt : attempts) {
            assertEquals(root.getScopeId(), attempt.getParentScopeId());
        }
        List<PerformanceLogEvent> calls = ends(PerformanceActivity.STATEMENT_SERVER_CALL);
        for (int i = 0; i < calls.size(); i++) {
            assertEquals(attempts.get(i).getScopeId(), calls.get(i).getParentScopeId());
        }
    }

    @Test
    void auditedResourceKeySurvivesExceptionWrapping() {
        SQLServerException failure = assertThrows(SQLServerException.class,
                () -> SQLServerException.makeFromDriverErrorWithResourceKey(null, null, "SECRET", null, false,
                        "R_noResultset"));
        SQLServerException wrapper = new SQLServerException("SECRET wrapper", null, 0, failure);
        StatementTelemetryError error = StatementTelemetryError.classify(wrapper, "server_call", null);
        assertEquals("result_contract", error.category);
        assertEquals("jdbc:R_noResultset", error.attributes.get("mssql.error.code"));
        assertEquals("canceled", StatementTelemetryError.classify(new SQLException("SECRET", "HY008"), "attempt", null).category);
    }

    @Test
    void connectionAndStatementScopesShareOneUniqueSequence() throws Exception {
        SQLServerPreparedStatement statement = prepared();
        try (PerformanceLog.Scope open = PerformanceLog.createConnectionOpenScope(connection, true);
                PerformanceLog.Scope root = PerformanceLog.createStatementInvocationScope(statement, statement.userSQL)) {
            PerformanceLog.createStatementAttemptScope(statement, statement.userSQL);
            PerformanceLog.completeStatementAttempt(statement, null);
        }
        assertEquals(collector.starts.size(), collector.starts.stream().map(PerformanceLogEvent::getScopeId).distinct().count());
        assertEquals(0, ends(PerformanceActivity.STATEMENT_INVOCATION).get(0).getParentScopeId());
    }

    @Test
    void emptyBulkBatchStillHasOneInvocationAndNoFabricatedAttempt() throws Exception {
        for (boolean large : new boolean[] {false, true}) {
            collector.ends.clear();
            SQLServerPreparedStatement statement = prepared();
            set(SQLServerPreparedStatement.class, statement, "useBulkCopyForBatchInsert", true);
            if (large) {
                assertArrayEquals(new long[0], statement.executeLargeBatch());
            } else {
                assertArrayEquals(new int[0], statement.executeBatch());
            }
            List<PerformanceLogEvent> roots = ends(PerformanceActivity.STATEMENT_INVOCATION);
            assertEquals(1, roots.size());
            assertEquals(0L, roots.get(0).getAttributes().get("mssql.statement.attempt_count"));
            assertEquals(0L, roots.get(0).getAttributes().get("mssql.statement.batch_size"));
            assertEquals("success", roots.get(0).getAttributes().get("mssql.statement.outcome"));
        }
    }

    @Test
    void nestedHelperCannotCreateAnotherInvocationRoot() throws Exception {
        SQLServerPreparedStatement statement = prepared();
        try (PerformanceLog.Scope root = PerformanceLog.createStatementInvocationScope(statement, statement.userSQL)) {
            try (PerformanceLog.Scope helper = PerformanceLog.createStatementInvocationScope(statement, statement.userSQL)) {}
            assertNotNull(StatementPerformanceState.current(statement));
        }
        assertEquals(1, ends(PerformanceActivity.STATEMENT_INVOCATION).size());
        assertNull(StatementPerformanceState.current(statement));
    }

    @Test
    void internalRetriesReplaceRatherThanNestOrDoubleCountAttempts() throws Exception {
        SQLServerPreparedStatement statement = prepared();
        for (String reason : new String[] {"invalid_handle_retry", "enclave_retry"}) {
            collector.ends.clear();
            try (PerformanceLog.Scope root = PerformanceLog.createStatementInvocationScope(statement, statement.userSQL)) {
                PerformanceLog.createStatementAttemptScope(statement, statement.userSQL);
                SQLException failure = new SQLException("SECRET");
                try (PerformanceLog.Scope call = call(statement)) {
                    call.setException(failure);
                }
                PerformanceLog.retryStatementAttempt(statement, failure, reason, statement.userSQL);
                // The outer execution wrapper must not count the internal retry a second time.
                try (PerformanceLog.Scope ignored = PerformanceLog.createStatementAttemptScope(statement, statement.userSQL);
                        PerformanceLog.Scope call = call(statement)) {}
                PerformanceLog.completeStatementAttempt(statement, null);
            }
            List<PerformanceLogEvent> attempts = ends(PerformanceActivity.STATEMENT_ATTEMPT);
            assertEquals(2, attempts.size());
            assertEquals("failure", attempts.get(0).getAttributes().get("mssql.statement.attempt_outcome"));
            assertEquals("initial", attempts.get(0).getAttributes().get("mssql.statement.attempt_reason"));
            assertEquals("success", attempts.get(1).getAttributes().get("mssql.statement.attempt_outcome"));
            assertEquals(reason, attempts.get(1).getAttributes().get("mssql.statement.attempt_reason"));
            PerformanceLogEvent root = ends(PerformanceActivity.STATEMENT_INVOCATION).get(0);
            assertEquals(2L, root.getAttributes().get("mssql.statement.attempt_count"));
            assertEquals(1L, root.getAttributes().get("mssql.statement.retry_count"));
            assertEquals("success", root.getAttributes().get("mssql.statement.outcome"));
            assertNull(root.getException());
            assertEquals(attempts.get(0).getParentScopeId(), attempts.get(1).getParentScopeId());
            List<PerformanceLogEvent> calls = ends(PerformanceActivity.STATEMENT_SERVER_CALL);
            for (int i = 0; i < 2; i++) {
                assertEquals(attempts.get(i).getScopeId(), calls.get(i).getParentScopeId());
                assertEquals((long) i + 1, calls.get(i).getAttributes().get("mssql.statement.attempt"));
            }
            assertNull(StatementPerformanceState.current(statement));
        }
    }

    @Test
    void terminalInternalRetryFailsOnlyItsOwnAttemptAndTheOwningRoot() throws Exception {
        SQLServerPreparedStatement statement = prepared();
        SQLException terminal = new SQLException("SECRET terminal");
        try (PerformanceLog.Scope root = PerformanceLog.createStatementInvocationScope(statement, statement.userSQL)) {
            PerformanceLog.createStatementAttemptScope(statement, statement.userSQL);
            PerformanceLog.retryStatementAttempt(statement, new SQLException("SECRET first"), "enclave_retry", statement.userSQL);
            try (PerformanceLog.Scope call = call(statement)) {
                call.setException(terminal);
            }
            PerformanceLog.completeStatementAttempt(statement, terminal);
            root.setException(terminal);
        }
        PerformanceLogEvent root = ends(PerformanceActivity.STATEMENT_INVOCATION).get(0);
        assertEquals("failure", root.getAttributes().get("mssql.statement.outcome"));
        assertSame(terminal, root.getException());
        assertEquals(2L, root.getAttributes().get("mssql.statement.attempt_count"));
        assertTrue(collector.ends.stream().allMatch(event -> !event.getAttributes().toString().contains("SECRET")));
        assertNull(StatementPerformanceState.current(statement));
    }

    @Test
    void plainEmptyBatchHasOneRootForEachPublicApi() throws Exception {
        SQLServerStatement statement = new SQLServerStatement(connection, ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY, SQLServerStatementColumnEncryptionSetting.USE_CONNECTION_SETTING);
        assertArrayEquals(new int[0], statement.executeBatch());
        assertArrayEquals(new long[0], statement.executeLargeBatch());
        List<PerformanceLogEvent> roots = ends(PerformanceActivity.STATEMENT_INVOCATION);
        assertEquals(2, roots.size());
        assertEquals("execute_batch", roots.get(0).getAttributes().get("mssql.statement.api"));
        assertEquals("execute_large_batch", roots.get(1).getAttributes().get("mssql.statement.api"));
        assertNull(StatementPerformanceState.current(statement));
    }

    @Test
    void bulkCopyPublicApisOwnSuccessAndFailureAndReportActualProtocol() throws Exception {
        connection.metadataStatement = mock(SQLServerStatement.class);
        SQLServerResultSet metadata = mock(SQLServerResultSet.class);
        when(connection.metadataStatement.executeQueryInternal(anyString())).thenReturn(metadata);
        for (boolean large : new boolean[] {false, true}) {
            for (boolean fail : new boolean[] {false, true}) {
                collector.ends.clear();
                SQLServerPreparedStatement statement = prepared();
                statement.batchParamValues = new ArrayList<>();
                statement.batchParamValues.add(new Parameter[0]);
                set(SQLServerPreparedStatement.class, statement, "useBulkCopyForBatchInsert", true);
                set(SQLServerPreparedStatement.class, statement, "bcOperationTableName", "test");
                set(SQLServerPreparedStatement.class, statement, "bcOperationColumnList", new ArrayList<>(java.util.Arrays.asList("x")));
                set(SQLServerPreparedStatement.class, statement, "bcOperationValueList", new ArrayList<>(java.util.Arrays.asList("1")));
                SQLServerBulkCopy bulkCopy = mock(SQLServerBulkCopy.class);
                set(SQLServerPreparedStatement.class, statement, "bcOperation", bulkCopy);
                if (fail) {
                    doThrow(new SQLServerException("SECRET", null)).when(bulkCopy).writeToServer(any(ISQLServerBulkData.class));
                    if (large) {
                        assertThrows(BatchUpdateException.class, statement::executeLargeBatch);
                    } else {
                        assertThrows(BatchUpdateException.class, statement::executeBatch);
                    }
                } else if (large) {
                    assertArrayEquals(new long[] {1}, statement.executeLargeBatch());
                } else {
                    assertArrayEquals(new int[] {1}, statement.executeBatch());
                }
                verify(bulkCopy).writeToServer(any(ISQLServerBulkData.class));
                List<PerformanceLogEvent> roots = ends(PerformanceActivity.STATEMENT_INVOCATION);
                assertEquals(1, roots.size());
                PerformanceLogEvent root = roots.get(0);
                assertEquals(fail ? "failure" : "success", root.getAttributes().get("mssql.statement.outcome"));
                assertEquals(1L, root.getAttributes().get("mssql.statement.attempt_count"));
                assertEquals(1L, root.getAttributes().get("mssql.statement.batch_size"));
                PerformanceLogEvent call = ends(PerformanceActivity.STATEMENT_SERVER_CALL).get(0);
                assertEquals("bulk_copy", call.getAttributes().get("mssql.statement.protocol"));
                assertEquals("bulk_copy", call.getAttributes().get("mssql.statement.protocol_operation"));
                assertEquals(ends(PerformanceActivity.STATEMENT_ATTEMPT).get(0).getScopeId(), call.getParentScopeId());
                assertNull(StatementPerformanceState.current(statement));
            }
        }
    }

    private PerformanceLog.Scope call(SQLServerStatement statement) {
        return PerformanceLog.createScope(PerformanceLog.perfLoggerStatement, connection, statement.getStatementID(),
                statement, "select 1", PerformanceActivity.STATEMENT_SERVER_CALL);
    }

    private SQLServerPreparedStatement prepared() throws Exception {
        return new SQLServerPreparedStatement(connection, "INSERT INTO test VALUES (1)", ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY, SQLServerStatementColumnEncryptionSetting.USE_CONNECTION_SETTING);
    }

    private List<PerformanceLogEvent> ends(PerformanceActivity activity) {
        List<PerformanceLogEvent> result = new ArrayList<>();
        for (PerformanceLogEvent event : collector.ends) {
            if (event.getActivity() == activity) {
                result.add(event);
            }
        }
        return result;
    }

    private static void set(Class<?> type, Object target, String name, Object value) throws Exception {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static class StubConnection extends SQLServerConnection {
        SQLServerStatement metadataStatement;
        Long updateCount;
        SQLServerException executionFailure;
        boolean realCommand;
        SQLServerException responseFailure;
        SQLServerException firstResponseFailure;
        SQLServerException buildFailure;
        boolean enclaveRetry;
        boolean pooling;
        boolean failInResults;
        long firstRequestNanos;

        @Override
        boolean doesServerSupportEnclaveRetry() {
            return enclaveRetry;
        }

        @Override
        public boolean isStatementPoolingEnabled() {
            return pooling;
        }

        StubConnection() throws Exception {
            super("test");
            activeConnectionProperties = new java.util.Properties();
            Field cache = SQLServerConnection.class.getDeclaredField("preparedStatementHandleCache");
            cache.setAccessible(true);
            cache.set(this, mock(cache.getType()));
        }

        @Override
        public Statement createStatement(int type, int concurrency, int holdability,
                SQLServerStatementColumnEncryptionSetting encryption) throws SQLServerException {
            if (metadataStatement != null) {
                return metadataStatement;
            }
            throw new AssertionError("Unexpected metadata query");
        }

        @Override
        boolean executeCommand(TDSCommand command) throws SQLServerException {
            try {
                if (realCommand) {
                    TDSReader reader = mock(TDSReader.class);
                    when(reader.getConnection()).thenReturn(this);
                    when(reader.getCommand()).thenReturn(command);
                    if (responseFailure != null) {
                        if (failInResults) {
                            when(reader.peekTokenType()).thenThrow(firstResponseFailure, responseFailure).thenReturn(-1);
                        } else if (firstResponseFailure != null) {
                            when(reader.readPacket()).thenThrow(firstResponseFailure, responseFailure);
                        } else {
                            when(reader.readPacket()).thenThrow(responseFailure);
                        }
                    }
                    TDSWriter writer = mock(TDSWriter.class);
                    doAnswer(invocation -> {
                        if (firstRequestNanos == 0) {
                            firstRequestNanos = System.nanoTime();
                        }
                        return null;
                    }).when(writer).startMessage(eq(command), anyByte());
                    if (buildFailure != null) {
                        // The prepared RPC builder writes Unicode RPC strings, not direct SQL strings.
                        doThrow(buildFailure).doNothing().when(writer).writeRPCStringUnicode(anyString());
                    }
                    set(TDSCommand.class, command, "tdsWriter", writer);
                    set(TDSCommand.class, command, "tdsReader", reader);
                    return command.doExecute();
                }
                if (updateCount != null) {
                    Field field = command.getClass().getDeclaredField("stmt");
                    field.setAccessible(true);
                    ((SQLServerStatement) field.get(command)).updateCount = updateCount;
                    if (executionFailure != null) {
                        throw executionFailure;
                    }
                    return false;
                }
                set(command.getClass(), command, "updateCounts", new long[] {1, -3});
                set(command.getClass(), command, "batchException", new SQLServerException("SECRET", null));
                return false;
            } catch (SQLServerException e) {
                throw e;
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }
    }
}