/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc;

import static com.microsoft.sqlserver.jdbc.SQLServerConnection.getCachedParsedSQL;
import static com.microsoft.sqlserver.jdbc.SQLServerConnection.parseAndCacheSQL;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.sql.BatchUpdateException;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.NClob;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.SQLType;
import java.sql.SQLXML;
import java.sql.Statement;
import java.text.MessageFormat;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Locale;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Vector;
import java.util.logging.Level;

import com.microsoft.sqlserver.jdbc.SQLServerConnection.CityHash128Key;
import com.microsoft.sqlserver.jdbc.SQLServerConnection.PreparedStatementHandle;


/**
 * Provides an implementation of java.sql.PreparedStatement interface that assists in preparing Statements for SQL
 * Server.
 * <p>
 * SQLServerPreparedStatement prepares a statement using SQL Server's sp_prepexec and re-uses the returned statement
 * handle for each subsequent execution of the statement (typically using different parameters provided by the user)
 * <p>
 * SQLServerPreparedStatement supports batching whereby a set of prepared statements are executed in a single database
 * round trip to improve runtime performance.
 * <p>
 * With {@code prepareMethod=none}, or eligible {@code scopeTempTablesToConnection} statements, direct batches combine
 * parameter sets into one SQL script. Update counts are assigned in response order, not by parameter-set identity.
 * Conditional or compound SQL can produce multiple results per entry, so counts (including those in a
 * {@link BatchUpdateException}) may not identify which entry succeeded or failed. Later results are still inspected
 * for errors after the count array is full. Unexpected result sets are consumed with row-error propagation and rejected.
 * Use {@code prepareMethod=prepexec} when per-entry execution boundaries are required; do not retry entries solely
 * from ambiguous direct-batch counts, since their database changes may already have occurred.
 * <p>
 * The API javadoc for JDBC API methods that this class implements are not repeated here. Please see Sun's JDBC API
 * interfaces javadoc for those details.
 */
public class SQLServerPreparedStatement extends SQLServerStatement implements ISQLServerPreparedStatement {
    /**
     * Always update serialVersionUID when prompted.
     */
    private static final long serialVersionUID = -6292257029445685221L;

    /** delimiter for multiple statements in a single batch */
    @SuppressWarnings("unused")
    private static final int BATCH_STATEMENT_DELIMITER_TDS_71 = 0x80;
    private static final int BATCH_STATEMENT_DELIMITER_TDS_72 = 0xFF;

    private static final String EXECUTE_BATCH_STRING = "executeBatch";
    private static final String ACTIVITY_ID = " ActivityId: ";

    /** batch statement delimiter */
    static final int NBATCH_STATEMENT_DELIMITER = BATCH_STATEMENT_DELIMITER_TDS_72;

    /** The prepared type definitions */
    private String preparedTypeDefinitions;

    /** Processed SQL statement text, may not be same as what user initially passed. */
    final String userSQL;

    /** Parameter positions in processed SQL statement text. */
    final int[] userSQLParamPositions;

    /** SQL statement with expanded parameter tokens */
    private String preparedSQL;

    /** True if this execute has been called for this statement at least once */
    private boolean isExecutedAtLeastOnce = false;

    /** True if sp_prepare was called **/
    private boolean isSpPrepareExecuted = false;

    /**
     * Indicates whether sp_prepexec (combined prepare+execute) was used for the current execution.
     * Reset to false at the start of each doPrepExec() call, then set based on the execution path:
     *
     * Used in doExecutePreparedStatement() to select the correct PerformanceActivity
     * (STATEMENT_PREPEXEC vs STATEMENT_EXECUTE) for performance tracking.
     */
    private boolean isPrepExecUsed = false;

    /** Reference to cache item for statement handle pooling. Only used to decrement ref count on statement close. */
    private transient PreparedStatementHandle cachedPreparedStatementHandle;

    /** Hash of user supplied SQL statement used for various cache lookups */
    private CityHash128Key sqlTextCacheKey;

    /**
     * Array with parameter names generated in buildParamTypeDefinitions For mapping encryption information to
     * parameters, as the second result set returned by sp_describe_parameter_encryption doesn't depend on order of
     * input parameter
     **/
    private ArrayList<String> parameterNames;

    /** Set to true if the statement is a stored procedure call that expects a return value */
    final boolean bReturnValueSyntax;

    /** user FMTOnly flag */
    private boolean useFmtOnly = this.connection.getUseFmtOnly();

    /**
     * The number of OUT parameters to skip in the response to get to the first app-declared OUT parameter.
     *
     * When executing prepared and callable statements and/or statements that produce cursored results, the first OUT
     * parameters returned by the server contain the internal values like the prepared statement handle and the cursor
     * ID and row count. This value indicates how many of those internal OUT parameters were in the response.
     */
    int outParamIndexAdjustment;

    /** Set of parameter values in the current batch */
    ArrayList<Parameter[]> batchParamValues;

    /** The prepared statement handle returned by the server */
    private int prepStmtHandle = 0;

    /** Statement used for getMetadata(). Declared as a field to facilitate closing the statement. */
    private SQLServerStatement internalStmt = null;

    private void setPreparedStatementHandle(int handle) {
        this.prepStmtHandle = handle;
    }

    /**
     * boolean value for deciding if the driver should use bulk copy API for batch inserts
     */
    private boolean useBulkCopyForBatchInsert;

    /**
     * Flag indicating whether this statement will use direct SQL execution
     * (PKT_QUERY)
     * instead of prepared statements (PKT_RPC). Calculated once in constructor
     * based on:
     * - prepareMethod=none (always direct SQL), or
     * - prepareMethod=scopeTempTablesToConnection AND temp table operations are
     * detected
     * It is cleared when a parameter that cannot be inlined as a literal is found, see
     * retryRejectedDirectSqlAsRpc().
     */
    private boolean isDirectSqlExecution;

    /**
     * Flag indicating that this statement is sent as an unprepared sp_executesql RPC with typed parameters: no server
     * handle is created or cached, and the statement is never executed as a direct SQL batch. It is set in the
     * constructor for a stored procedure call while prepareMethod=none, and later when a direct SQL statement has a
     * parameter that cannot be inlined as a literal, see retryRejectedDirectSqlAsRpc().
     */
    private boolean useUnpreparedRpc;

    /**
     * Set by checkDirectSqlParameter() when it rejects a parameter, so that the caller can tell this rejection from
     * any other exception.
     */
    private boolean directSqlParameterRejected = false;

    /**
     * Whether the last request built by doPrepExec was an sp_executesql RPC, which never uses a prepared handle.
     */
    private boolean isExecuteSqlUsed = false;

    /**
     * Flag indicating whether to use sp_prepexec (true) or sp_prepare (false) for
     * prepared statement execution. Only relevant when
     * isDirectSqlExecution is false.
     */
    private final boolean usePrepExec;

    @Override
    String statementProtocol() {
        return telemetryBulkCopy ? "bulk_copy" : isDirectSqlExecution ? "sql_batch" : "rpc";
    }

    @Override
    String statementProtocolOperation(PerformanceActivity activity) {
        if (telemetryBulkCopy) {
            return "bulk_copy";
        }
        if (expectCursorOutParams) {
            return expectPrepStmtHandle ? "cursor_prepexec" : "cursor_execute";
        }
        if (activity == PerformanceActivity.STATEMENT_PREPARE) {
            return "sp_prepare";
        }
        if (activity == PerformanceActivity.STATEMENT_PREPEXEC) {
            return "sp_prepexec";
        }
        if (executeMethod == EXECUTE_BATCH) {
            return isDirectSqlExecution ? "direct_sql_batch" : "prepared_batch";
        }
        if (isDirectSqlExecution) {
            return "direct_sql";
        }
        return hasPreparedStatementHandle() ? "sp_execute" : "sp_executesql";
    }

    /**
     * For caching data related to batch insert with bulkcopy
     */
    private SQLServerBulkCopy bcOperation = null;
    private transient boolean telemetryBulkCopy;

    private void writeBatchWithBulkCopy(SQLServerBulkBatchInsertRecord batchRecord) throws SQLServerException {
        telemetryBulkCopy = true;
        try (PerformanceLog.Scope call = PerformanceLog.createScope(PerformanceLog.perfLoggerStatement, connection,
                getStatementID(), this, userSQL, PerformanceActivity.STATEMENT_SERVER_CALL)) {
            try {
                bcOperation.writeToServer(batchRecord);
            } catch (SQLServerException e) {
                call.setException(e);
                throw e;
            }
        } finally {
            telemetryBulkCopy = false;
        }
    }

    /**
     * Bulkcopy operation table name
     */
    private String bcOperationTableName = null;

    /**
     * Bulkcopy operation column list
     */
    private ArrayList<String> bcOperationColumnList = null;

    /**
     * Bulkcopy operation value list
     */
    private ArrayList<String> bcOperationValueList = null;

    /**
     * Remembers a rejected SQL trailer for the lifetime of this statement, whose SQL text does not change.
     * Unlike batch parameters, this decision must survive clearBatch() and execution failures. It is separate
     * from the configured Bulk Copy option and is not set for database or runtime failures.
     */
    private boolean bulkCopyHasUnsupportedTrailingSQL;

    /** Returns the prepared statement SQL */
    @Override
    public String toString() {
        return "sp_executesql SQL: " + preparedSQL;
    }

    /**
     * Returns the prepared statement's useBulkCopyForBatchInsert value.
     * 
     * @return Per the description.
     * @throws SQLServerException
     *         when an error occurs
     */
    @SuppressWarnings("unused")
    private boolean getUseBulkCopyForBatchInsert() throws SQLServerException {
        checkClosed();
        return useBulkCopyForBatchInsert;
    }

    /**
     * Sets the prepared statement's useBulkCopyForBatchInsert value.
     * 
     * @param useBulkCopyForBatchInsert
     *        the boolean value
     * @throws SQLServerException
     *         when an error occurs
     */
    @SuppressWarnings("unused")
    private void setUseBulkCopyForBatchInsert(boolean useBulkCopyForBatchInsert) throws SQLServerException {
        checkClosed();
        this.useBulkCopyForBatchInsert = useBulkCopyForBatchInsert;
    }

    @Override
    public int getPreparedStatementHandle() throws SQLServerException {
        checkClosed();
        return prepStmtHandle;
    }

    @Override
    public void defineParameterType(int parameterIndex, int sqlType, int maxLength) throws SQLServerException {
        checkClosed();
        // Validate that sqlType is one of the supported character or binary types.
        // The sqlType identifies the type family (character or binary) and is enforced
        // at execution time — the setter must produce a type in the same family.
        // The maxLength hint will take precedence over any scaleOrLength provided via setObject().
        switch (sqlType) {
            case java.sql.Types.VARCHAR:
            case java.sql.Types.CHAR:
            case java.sql.Types.NVARCHAR:
            case java.sql.Types.NCHAR:
            case java.sql.Types.VARBINARY:
            case java.sql.Types.BINARY:
                if (maxLength <= 0) {
                    MessageFormat form = new MessageFormat(
                            SQLServerException.getErrString("R_invalidParameterLength"));
                    SQLServerException.makeFromDriverError(connection, this,
                            form.format(new Object[] {maxLength}), null, false);
                }
                break;
            default:
                String typeName;
                try {
                    typeName = java.sql.JDBCType.valueOf(sqlType).getName() + " (" + sqlType + ")";
                } catch (IllegalArgumentException e) {
                    typeName = String.valueOf(sqlType);
                }
                MessageFormat form = new MessageFormat(
                        SQLServerException.getErrString("R_unsupportedTypeForDefineParamType"));
                SQLServerException.makeFromDriverError(connection, this,
                        form.format(new Object[] {typeName}), null, false);
        }
        Parameter param = setterGetParam(parameterIndex);
        param.setDefineParameterTypeSqlType(sqlType);
        param.setDefineParameterTypeLengthHint(maxLength);
    }

    /**
     * Returns true if this statement has a server handle.
     * 
     * @return Per the description.
     */
    private boolean hasPreparedStatementHandle() {
        return 0 < prepStmtHandle;
    }

    /**
     * Resets the server handle for this prepared statement to no handle.
     */
    private boolean resetPrepStmtHandle(boolean discardCurrentCacheItem) {
        boolean statementPoolingUsed = null != cachedPreparedStatementHandle;
        // Return to pool and decrement reference count
        // Make sure the cached handle does not get re-used more.
        if (statementPoolingUsed && discardCurrentCacheItem) {
            cachedPreparedStatementHandle.setIsExplicitlyDiscarded();
        }
        prepStmtHandle = 0;
        return statementPoolingUsed;
    }

    /** Flag set to true when statement execution is expected to return the prepared statement handle */
    private boolean expectPrepStmtHandle = false;

    /**
     * Flag set to true when all encryption metadata of inOutParam is retrieved
     */
    private boolean encryptionMetadataIsRetrieved = false;

    /**
     * local user SQL
     */
    private String localUserSQL;

    /**
     * crypto meta batch
     */
    private Vector<CryptoMetadata> cryptoMetaBatch = new Vector<>();

    /**
     * Listener to clear the {@link SQLServerPreparedStatement#prepStmtHandle} and
     * {@link SQLServerPreparedStatement#cachedPreparedStatementHandle} before reconnecting.
     */
    private ReconnectListener clearPrepStmtHandleOnReconnectListener;

    /**
     * Constructs a SQLServerPreparedStatement.
     * 
     * @param conn
     *        the connection
     * @param sql
     *        the user's sql
     * @param nRSType
     *        the result set type
     * @param nRSConcur
     *        the result set concurrency
     * @param stmtColEncSetting
     *        the statement column encryption setting
     * @throws SQLServerException
     *         when an error occurs
     */
    SQLServerPreparedStatement(SQLServerConnection conn, String sql, int nRSType, int nRSConcur,
            SQLServerStatementColumnEncryptionSetting stmtColEncSetting) throws SQLServerException {
        super(conn, nRSType, nRSConcur, stmtColEncSetting);

        clearPrepStmtHandleOnReconnectListener = this::clearPrepStmtHandle;
        connection.registerBeforeReconnectListener(clearPrepStmtHandleOnReconnectListener);

        if (null == sql) {
            MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_NullValue"));
            Object[] msgArgs1 = {"Statement SQL"};
            throw new SQLServerException(form.format(msgArgs1), null);
        }

        stmtPoolable = true;

        // Create a cache key for this statement.
        sqlTextCacheKey = new CityHash128Key(sql);

        // Parse or fetch SQL metadata from cache.
        ParsedSQLCacheItem parsedSQL = getCachedParsedSQL(sqlTextCacheKey);
        if (null != parsedSQL) {
            if (null != connection && connection.isStatementPoolingEnabled()) {
                isExecutedAtLeastOnce = true;
            }
        } else {
            parsedSQL = parseAndCacheSQL(sqlTextCacheKey, sql);
        }

        // Retrieve meta data from cache item.
        procedureName = parsedSQL.procedureName;
        bReturnValueSyntax = parsedSQL.bReturnValueSyntax;
        userSQL = parsedSQL.processedSQL;
        userSQLParamPositions = parsedSQL.parameterPositions;
        initParams(userSQLParamPositions.length);
        useBulkCopyForBatchInsert = conn.getUseBulkCopyForBatchInsert();

        // Calculate prepare method flags once in constructor since prepareMethod and
        // userSQL
        // don't change after construction
        String prepareMethod = connection.getPrepareMethod();

        // A stored procedure call is never executed as a direct SQL batch. Under prepareMethod=none it is sent as an
        // unprepared RPC. Under scopeTempTablesToConnection it follows the regular prepared statement path. The JDBC
        // call syntax is already rewritten to EXEC in userSQL, so one scan of userSQL covers both forms. The scan runs
        // only for these two prepare methods.
        if (prepareMethod.equals(PrepareMethod.NONE.toString())) {
            boolean isProcedureCall = containsProcedureCall(userSQL);
            isDirectSqlExecution = !isProcedureCall;
            useUnpreparedRpc = isProcedureCall;
            usePrepExec = false;
            if (loggerExternal.isLoggable(Level.FINER)) {
                loggerExternal.finer(toString() + " prepareMethod=none: " + (isProcedureCall
                        ? "procedure call found, executing as an unprepared RPC (sp_executesql)."
                        : "no procedure call found, executing as a direct SQL batch."));
            }
        } else if (prepareMethod.equals(PrepareMethod.SCOPE_TEMP_TABLES_TO_CONNECTION.toString())) {
            useUnpreparedRpc = false;
            // The procedure call scan runs only when the SQL text uses temporary tables.
            boolean usesTempTables = containsTemporaryTableOperations(userSQL);
            boolean isProcedureCall = usesTempTables && containsProcedureCall(userSQL);
            if (usesTempTables && !isProcedureCall) {
                isDirectSqlExecution = true;
                usePrepExec = false;
            } else {
                isDirectSqlExecution = false;
                usePrepExec = true;
            }
            if (usesTempTables && loggerExternal.isLoggable(Level.FINER)) {
                loggerExternal.finer(toString() + " prepareMethod=scopeTempTablesToConnection: " + (isProcedureCall
                        ? "procedure call found, executing as a prepared RPC."
                        : "no procedure call found, executing as a direct SQL batch."));
            }
        } else if (prepareMethod.equals(PrepareMethod.PREPEXEC.toString())) {
            isDirectSqlExecution = false;
            useUnpreparedRpc = false;
            usePrepExec = true;
        } else {
            isDirectSqlExecution = false;
            useUnpreparedRpc = false;
            usePrepExec = false;
        }
    }

    /**
     * Closes the prepared statement's prepared handle.
     */
    private void closePreparedHandle() {
        connection.removeBeforeReconnectListener(clearPrepStmtHandleOnReconnectListener);

        if (!hasPreparedStatementHandle())
            return;

        // If the connection is already closed, don't bother trying to close
        // the prepared handle. We won't be able to, and it's already closed
        // on the server anyway.
        if (connection.isSessionUnAvailable()) {
            if (loggerExternal.isLoggable(Level.FINER))
                loggerExternal.finer(
                        this + ": Not closing PreparedHandle:" + prepStmtHandle + "; connection is already closed.");
        } else {
            isExecutedAtLeastOnce = false;
            final int handleToClose = prepStmtHandle;

            // Handle unprepare actions through statement pooling.
            if (resetPrepStmtHandle(false)) {
                connection.returnCachedPreparedStatementHandle(cachedPreparedStatementHandle);
            }
            // If no reference to a statement pool cache item is found handle unprepare actions through batching @
            // connection level.
            else if (connection.isPreparedStatementUnprepareBatchingEnabled()) {
                connection.enqueueUnprepareStatementHandle(
                        connection.new PreparedStatementHandle(null, handleToClose, executedSqlDirectly, true));
            } else {
                // Non batched behavior (same as pre batch clean-up implementation)
                if (loggerExternal.isLoggable(Level.FINER))
                    loggerExternal.finer(this + ": Closing PreparedHandle:" + handleToClose);

                final class PreparedHandleClose extends UninterruptableTDSCommand {
                    /**
                     * Always update serialVersionUID when prompted.
                     */
                    private static final long serialVersionUID = -8944096664249990764L;

                    PreparedHandleClose() {
                        super("closePreparedHandle");
                    }

                    final boolean doExecute() throws SQLServerException {
                        TDSWriter tdsWriter = startRequest(TDS.PKT_RPC);
                        tdsWriter.writeShort((short) 0xFFFF); // procedure name length -> use ProcIDs
                        tdsWriter.writeShort(
                                executedSqlDirectly ? TDS.PROCID_SP_UNPREPARE : TDS.PROCID_SP_CURSORUNPREPARE);
                        tdsWriter.writeByte((byte) 0); // RPC procedure option 1
                        tdsWriter.writeByte((byte) 0); // RPC procedure option 2
                        tdsWriter.sendEnclavePackage(null, null);
                        tdsWriter.writeRPCInt(null, handleToClose, false);
                        TDSParser.parse(startResponse(), getLogContext());
                        return true;
                    }
                }

                // Try to close the server cursor. Any failure is caught, logged, and ignored.
                try {
                    executeCommand(new PreparedHandleClose());
                } catch (SQLServerException e) {
                    if (loggerExternal.isLoggable(Level.FINER))
                        loggerExternal.log(Level.FINER,
                                this + ": Error (ignored) closing PreparedHandle:" + handleToClose, e);
                }

                if (loggerExternal.isLoggable(Level.FINER))
                    loggerExternal.finer(this + ": Closed PreparedHandle:" + handleToClose);
            }

            // Always run any outstanding discard actions as statement pooling always uses batched sp_unprepare.
            connection.unprepareUnreferencedPreparedStatementHandles(false);
        }
    }

    /**
     * Closes this prepared statement.
     *
     * Note that the public Statement.close() method performs all of the cleanup work through this internal method which
     * cannot throw any exceptions. This is done deliberately to ensure that ALL of the object's client-side and
     * server-side state is cleaned up as best as possible, even under conditions which would normally result in
     * exceptions being thrown.
     */
    @Override
    final void closeInternal() {
        super.closeInternal();

        // If we have a prepared statement handle, close it.
        closePreparedHandle();

        // Close the statement that was used to generate empty statement from getMetadata().
        try {
            if (null != internalStmt)
                internalStmt.close();
        } catch (SQLServerException e) {
            if (loggerExternal.isLoggable(Level.FINER))
                loggerExternal
                        .finer("Ignored error closing internal statement: " + e.getErrorCode() + " " + e.getMessage());
        } finally {
            internalStmt = null;
        }

        // Clean up client-side state
        batchParamValues = null;

        if (null != bcOperation) {
            bcOperation.close();
        }
    }

    /**
     * Initializes the statement parameters.
     * 
     * @param nParams
     *        Number of parameters to initialize.
     */
    final void initParams(int nParams) {
        inOutParam = new Parameter[nParams];
        for (int i = 0; i < nParams; i++) {
            inOutParam[i] = new Parameter(Util.shouldHonorAEForParameters(stmtColumnEncriptionSetting, connection),
                    connection.getStringParameterDefaultLength() > 0);
        }
    }

    @Override
    public final void clearParameters() throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "clearParameters");
        }
        checkClosed();
        encryptionMetadataIsRetrieved = false;
        cryptoMetaBatch.clear();
        int i;
        if (inOutParam == null)
            return;
        for (i = 0; i < inOutParam.length; i++) {
            inOutParam[i].clearInputValue();
        }
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "clearParameters");
        }
    }

    /**
     * Determines whether the statement needs to be reprepared based on a change in any of the type definitions of any
     * of the parameters due to changes in scale, length, etc., and, if so, sets the new type definition string.
     */
    private boolean buildPreparedStrings(Parameter[] params, boolean renewDefinition) throws SQLServerException {
        String newTypeDefinitions = buildParamTypeDefinitions(params, renewDefinition);
        if (null != preparedTypeDefinitions && newTypeDefinitions.equalsIgnoreCase(preparedTypeDefinitions))
            return false;

        preparedTypeDefinitions = newTypeDefinitions;

        /* Replace the parameter marker '?' with the param numbers @p1, @p2 etc */
        preparedSQL = replaceParameterMarkers(userSQL, userSQLParamPositions, params, bReturnValueSyntax);
        if (bRequestedGeneratedKeys)
            preparedSQL = preparedSQL + IDENTITY_QUERY;

        return true;
    }

    /**
     * Builds the parameter type definitons for a JDBC prepared statement that will be used to prepare the statement.
     * 
     * @param params
     *        the statement parameters
     * @param renewDefinition
     *        True if renewing parameter definition, False otherwise
     * @throws SQLServerException
     *         when an error occurs.
     * @return the required data type definitions.
     */
    private String buildParamTypeDefinitions(Parameter[] params, boolean renewDefinition) throws SQLServerException {
        if (null == params) {
            // params is set to null during closeInternal(). Treat this as a closed statement even if a concurrent close
            // is racing and the closed flag has not been observed yet.
            connection.checkClosed();
                SQLServerException.makeFromDriverErrorWithResourceKey(connection, this,
                    SQLServerException.getErrString("R_statementIsClosed"), null, false, "R_statementIsClosed");
            return "";
        }

        int nCols = params.length;
        if (nCols == 0)
            return "";

        // Output looks like @P0 timestamp, @P1 varchar
        int stringLen = nCols * 2; // @P
        stringLen += nCols; // spaces
        stringLen += nCols - 1; // commas
        if (nCols > 10)
            stringLen += 10 + ((nCols - 10) * 2); // @P{0-99} Numbers after p
        else
            stringLen += nCols; // @P{0-9} Numbers after p less than 10

        // Computing the type definitions up front, so we can get exact string lengths needed for the string builder.
        String[] typeDefinitions = new String[nCols];
        for (int i = 0; i < nCols; i++) {
            Parameter param = params[i];
            param.renewDefinition = renewDefinition;
            String typeDefinition = param.getTypeDefinition(connection, resultsReader());
            if (null == typeDefinition) {
                MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_valueNotSetForParameter"));
                Object[] msgArgs = {i + 1};
                SQLServerException.makeFromDriverErrorWithResourceKey(connection, this, form.format(msgArgs), null,
                    false, "R_valueNotSetForParameter");
            }
            typeDefinitions[i] = typeDefinition;
            stringLen += typeDefinition.length();

            // While we are getting type definitions, check if the params are output and extend the builder if so.
            stringLen += param.isOutput() ? 7 : 0;
        }

        StringBuilder sb = new StringBuilder(stringLen);
        char[] cParamName = new char[10];
        parameterNames = new ArrayList<>(nCols);

        for (int i = 0; i < nCols; i++) {
            if (i > 0)
                sb.append(',');

            int l = SQLServerConnection.makeParamName(i, cParamName, 0, false);
            String parameterName = String.valueOf(cParamName, 0, l);
            sb.append(parameterName);
            sb.append(' ');

            parameterNames.add(parameterName);
            sb.append(typeDefinitions[i]);

            if (params[i].isOutput())
                sb.append(" OUTPUT");
        }
        return sb.toString();
    }

    @Override
    public java.sql.ResultSet executeQuery() throws SQLServerException, SQLTimeoutException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "executeQuery");
        }
        if (loggerExternal.isLoggable(Level.FINER) && Util.isActivityTraceOn()) {
            loggerExternal.finer(toString() + ACTIVITY_ID + ActivityCorrelator.getCurrent().toString());
        }
        checkClosed();
        connection.unprepareUnreferencedPreparedStatementHandles(false);
        executeStatement(new PrepStmtExecCmd(this, EXECUTE_QUERY));
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "executeQuery");
        }
        return resultSet;
    }

    /**
     * Executes a query without cursoring for metadata.
     *
     * @throws SQLServerException
     * @return ResultSet
     * @throws SQLTimeoutException
     */
    final java.sql.ResultSet executeQueryInternal() throws SQLServerException, SQLTimeoutException {
        checkClosed();
        connection.unprepareUnreferencedPreparedStatementHandles(false);
        executeStatement(new PrepStmtExecCmd(this, EXECUTE_QUERY_INTERNAL));
        return resultSet;
    }

    @Override
    public int executeUpdate() throws SQLServerException, SQLTimeoutException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "executeUpdate");
        }
        if (loggerExternal.isLoggable(Level.FINER) && Util.isActivityTraceOn()) {
            loggerExternal.finer(toString() + ACTIVITY_ID + ActivityCorrelator.getCurrent().toString());
        }

        checkClosed();
        connection.unprepareUnreferencedPreparedStatementHandles(false);
        PrepStmtExecCmd command = new PrepStmtExecCmd(this, EXECUTE_UPDATE);
        try (PerformanceLog.Scope invocation = PerformanceLog.createStatementInvocationScope(this, userSQL)) {
            try {
                executeStatement(command);

                // this shouldn't happen, caller probably meant to call executeLargeUpdate
                if (updateCount < Integer.MIN_VALUE || updateCount > Integer.MAX_VALUE)
                    SQLServerException.makeFromDriverErrorWithResourceKey(connection, this,
                        SQLServerException.getErrString("R_updateCountOutofRange"), null, true,
                        "R_updateCountOutofRange");

                if (loggerExternal.isLoggable(Level.FINER)) {
                    loggerExternal.exiting(getClassNameLogging(), "executeUpdate", updateCount);
                }

                return (int) updateCount;
            } catch (SQLException e) {
                invocation.setException(e);
                throw e;
            }
        }
    }

    @Override
    public long executeLargeUpdate() throws SQLServerException, SQLTimeoutException {

        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "executeLargeUpdate");
        }
        if (loggerExternal.isLoggable(Level.FINER) && Util.isActivityTraceOn()) {
            loggerExternal.finer(toString() + ACTIVITY_ID + ActivityCorrelator.getCurrent().toString());
        }
        checkClosed();
        connection.unprepareUnreferencedPreparedStatementHandles(false);
        executeStatement(new PrepStmtExecCmd(this, EXECUTE_UPDATE), "execute_large_update");
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "executeLargeUpdate", updateCount);
        }
        return updateCount;
    }

    @Override
    public boolean execute() throws SQLServerException, SQLTimeoutException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "execute");
        }
        if (loggerExternal.isLoggable(Level.FINER) && Util.isActivityTraceOn()) {
            loggerExternal.finer(toString() + ACTIVITY_ID + ActivityCorrelator.getCurrent().toString());
        }
        checkClosed();
        ConfigurableRetryLogic.getInstance().storeLastQuery(this.userSQL);
        connection.unprepareUnreferencedPreparedStatementHandles(false);
        executeStatement(new PrepStmtExecCmd(this, EXECUTE));
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "execute", null != resultSet);
        }
        return null != resultSet;
    }

    /**
     * Prepare statement exec command
     */
    private final class PrepStmtExecCmd extends TDSCommand {
        /**
         * Always update serialVersionUID when prompted.
         */
        private static final long serialVersionUID = 4098801171124750861L;

        private final SQLServerPreparedStatement stmt;

        PrepStmtExecCmd(SQLServerPreparedStatement stmt, int executeMethod) {
            super(stmt.toString() + " executeXXX", queryTimeout, cancelQueryTimeoutSeconds);
            this.stmt = stmt;
            stmt.executeMethod = executeMethod;
        }

        final boolean doExecute() throws SQLServerException {
            stmt.doExecutePreparedStatement(this);
            return false;
        }

        @Override
        final void processResponse(TDSReader tdsReader) throws SQLServerException {
            ensureExecuteResultsReader(tdsReader);
            processExecuteResults();
        }
    }

    final void doExecutePreparedStatement(PrepStmtExecCmd command) throws SQLServerException {
        doExecutePreparedStatement(command, false);
    }

    private void doExecutePreparedStatement(PrepStmtExecCmd command, boolean inRetry) throws SQLServerException {
        resetForReexecute();

        // If this request might be a query (as opposed to an update) then make
        // sure we set the max number of rows and max field size for any ResultSet
        // that may be returned.
        //
        // If the app uses Statement.execute to execute an UPDATE or DELETE statement
        // and has called Statement.setMaxRows to limit the number of rows from an
        // earlier query, then the number of rows updated/deleted will be limited as
        // well.
        //
        // Note: similar logic in SQLServerStatement.doExecuteStatement
        setMaxRowsAndMaxFieldSize();

        if (loggerExternal.isLoggable(Level.FINER) && Util.isActivityTraceOn()) {
            loggerExternal.finer(toString() + ACTIVITY_ID + ActivityCorrelator.getCurrent().toString());
        }

        boolean hasExistingTypeDefinitions = preparedTypeDefinitions != null;
        boolean hasNewTypeDefinitions = true;
        if (!encryptionMetadataIsRetrieved) {
            hasNewTypeDefinitions = buildPreparedStrings(inOutParam, false);
        }

        if (connection.isAEv2() && !isInternalEncryptionQuery) {
            this.enclaveCEKs = connection.initEnclaveParameters(this, preparedSQL, preparedTypeDefinitions, inOutParam,
                    parameterNames);
            encryptionMetadataIsRetrieved = true;
            setMaxRowsAndMaxFieldSize();
            buildPreparedStrings(inOutParam, true);
        }

        if ((Util.shouldHonorAEForParameters(stmtColumnEncriptionSetting, connection)) && (0 < inOutParam.length)
                && !isInternalEncryptionQuery) {

            // retrieve parameter encryption metadata if they are not retrieved yet
            if (!encryptionMetadataIsRetrieved) {
                getParameterEncryptionMetadata(inOutParam);
                encryptionMetadataIsRetrieved = true;

                // maxRows is set to 0 when retrieving encryption metadata,
                // need to set it back
                setMaxRowsAndMaxFieldSize();
            }

            // fix an issue when inserting unicode into non-encrypted nchar column using setString() and AE is on on
            // Connection
            buildPreparedStrings(inOutParam, true);
        }

        boolean needsPrepare = true;

        // Retry execution if existing handle could not be re-used.
        for (int attempt = 1; attempt <= 2; ++attempt) {
            try {
                // Re-use handle if available, requires parameter definitions which are not available until here.
                if (reuseCachedHandle(hasNewTypeDefinitions, 1 < attempt)) {
                    hasNewTypeDefinitions = false;
                }

                // Start the request and detach the response reader so that we can
                // continue using it after we return.
                // Use PKT_QUERY for exec mode (direct execution), PKT_RPC for prepared
                // statements
                TDSWriter tdsWriter = command.startRequest(isDirectSqlExecution ? TDS.PKT_QUERY : TDS.PKT_RPC);

                needsPrepare = doPrepExec(tdsWriter, inOutParam, hasNewTypeDefinitions, hasExistingTypeDefinitions,
                        command);

                // End request build time tracking
                endCreationToFirstPacketTracking();

                // Track statement execution (PREPEXEC or EXECUTE based on execution path)
                try (PerformanceLog.Scope executeScope = PerformanceLog.createScope(
                        PerformanceLog.perfLoggerStatement,
                        connection,
                        getStatementID(),
                        this,
                        userSQL,
                        isPrepExecUsed ? PerformanceActivity.STATEMENT_PREPEXEC : PerformanceActivity.STATEMENT_EXECUTE)) {
                    try {
                        // Track server roundtrip time
                        startFirstPacketToFirstResponseTracking();
                        try {
                            ensureExecuteResultsReader(command.startResponse(getIsResponseBufferingAdaptive()));
                        } catch (SQLServerException e) {
                            recordFirstResponseFailure(e);
                            throw e;
                        } finally {
                            endFirstPacketToFirstResponseTracking();
                        }

                        startResults();
                        getNextResult(true);
                    } catch (SQLException e) {
                        executeScope.setException(e);
                        throw e;
                    }
                }
            } catch (SQLException e) {
                recordRequestBuildFailure(e);
                if (connection.isAEv2() && (e.getErrorCode() == SQLServerException.INVAID_ENCLAVE_SESSION_HANDLE_ERROR)) {
                    //If the exception received is as below then just invalidate the cache 
                    //code = '33195', SQL state = 'S0001': Internal enclave error. Enclave was provided with an invalid session handle. For more information, contact Customer Support Services..
                    //
                    connection.invalidateEnclaveSessionCache();
                }
                if (retryRejectedDirectSqlAsRpc()) {
                    // A parameter cannot be inlined as a literal and nothing was sent. Run the statement again as an RPC.
                    hasNewTypeDefinitions = buildPreparedStrings(inOutParam, false);
                    endCreationToFirstPacketTracking();
                    startCreationToFirstPacketTracking();
                    continue;
                }
                if (retryBasedOnFailedReuseOfCachedHandle(e, attempt, needsPrepare, false)) {
                    // Reset tracking for retry - end first to clear any incomplete scope
                    // from failed attempt before starting fresh tracking
                    endCreationToFirstPacketTracking();
                    PerformanceLog.retryStatementAttempt(this, e, "invalid_handle_retry", userSQL);
                    startCreationToFirstPacketTracking();
                    continue;
                } else if (!inRetry && connection.doesServerSupportEnclaveRetry()) {
                    // We only want to retry once, so no retrying if we're already in the second pass.
                    // If we are AE_v3, remove the failed entry and try again.
                    ParameterMetaDataCache.removeCacheEntry(connection, preparedSQL);
                    endCreationToFirstPacketTracking();
                    PerformanceLog.retryStatementAttempt(this, e, "enclave_retry", userSQL);
                    startCreationToFirstPacketTracking();
                    doExecutePreparedStatement(command, true);
                } else {
                    throw e;
                }
            }
            break;
        }

        if (EXECUTE_QUERY == executeMethod && null == resultSet) {
            SQLServerException.makeFromDriverErrorWithResourceKey(connection, this,
                SQLServerException.getErrString("R_noResultset"), null, true, "R_noResultset");
        } else if ((EXECUTE_UPDATE == executeMethod) && (null != resultSet) && !bRequestedGeneratedKeys) {
            SQLServerException.makeFromDriverErrorWithResourceKey(connection, this,
                SQLServerException.getErrString("R_resultsetGeneratedForUpdate"), null, false,
                "R_resultsetGeneratedForUpdate");
        }
    }

    /**
     * Returns if the execution should be retried because the re-used cached handle could not be re-used due to server
     * side state changes.
     */
    private boolean retryBasedOnFailedReuseOfCachedHandle(SQLException e, int attempt, boolean needsPrepare,
            boolean isBatch) {
        // Only retry based on these error codes and if statementPooling is enabled:
        // 586: The prepared statement handle %d is not valid in this context. Please verify that current database, user
        // default schema, and
        // ANSI_NULLS and QUOTED_IDENTIFIER set options are not changed since the handle is prepared.
        // 8179: Could not find prepared statement with handle %d.
        // An sp_executesql RPC never reuses a prepared handle, so these errors are not cached-handle failures and the
        // statement must not be executed again.
        if (isExecuteSqlUsed || (needsPrepare && !isBatch))
            return false;
        return 1 == attempt && (586 == e.getErrorCode() || 8179 == e.getErrorCode())
                && connection.isStatementPoolingEnabled();
    }

    /**
     * Decides whether to consume INSERT DONEINPROC tokens on the {@code execute()} path
     * (only reached when {@code onDone()} matches {@code EXECUTE == executeMethod}). Consume when
     * generated keys are requested so the parser reaches the injected {@code SCOPE_IDENTITY()}
     * ResultSet (PR #2554 / #2740 / #2742); otherwise do not consume, so every update count in
     * compound SQL (e.g. {@code DELETE; INSERT; INSERT; UPDATE; INSERT; SELECT}) and the trailing
     * SELECT are preserved (GitHub #2722 / #2940) — per the documented contract that
     * {@code lastUpdateCount} applies only to {@code executeUpdate()}, while all other execute
     * methods return all results and update counts
     * (<a href="https://learn.microsoft.com/en-us/sql/connect/jdbc/setting-the-connection-properties#lastupdatecount">lastUpdateCount</a>).
     * The {@code EXECUTE_UPDATE} branch below is defensive only and unreachable today.
     */
    @Override
    protected boolean shouldConsumeInsertDoneToken() {
        if (bRequestedGeneratedKeys) {
            return true;
        }
        if (EXECUTE_UPDATE == executeMethod) {
            return connection.useLastUpdateCount();
        }
        return false;
    }

    /**
     * Consumes the OUT parameter for the statement object itself.
     *
     * When a prepared statement handle is expected as the first OUT parameter from PreparedStatement or
     * CallableStatement execution, then it gets consumed here.
     */
    @Override
    boolean consumeExecOutParam(TDSReader tdsReader) throws SQLServerException {
        final class PrepStmtExecOutParamHandler extends StmtExecOutParamHandler {

            PrepStmtExecOutParamHandler(SQLServerStatement statement) {
                super(statement);
            }

            @Override
            boolean onRetValue(TDSReader tdsReader) throws SQLServerException {
                // If no prepared statement handle is expected at this time
                // then don't consume this OUT parameter as it does not contain
                // a prepared statement handle.
                if (!expectPrepStmtHandle)
                    return super.onRetValue(tdsReader);

                // If a prepared statement handle is expected then consume it
                // and continue processing.
                expectPrepStmtHandle = false;
                Parameter param = new Parameter(
                        Util.shouldHonorAEForParameters(stmtColumnEncriptionSetting, connection));
                param.skipRetValStatus(tdsReader);

                setPreparedStatementHandle(param.getInt(tdsReader, statement));

                // Cache the reference to the newly created handle, NOT for cursorable handles.
                // Check pooling before constructing the key; the cache method's guard runs after argument evaluation.
                if (null == cachedPreparedStatementHandle && !isCursorable(executeMethod)
                        && connection.isStatementPoolingEnabled()) {
                    cachedPreparedStatementHandle = connection.registerCachedPreparedStatementHandle(
                            new CityHash128Key(preparedSQL, preparedTypeDefinitions), prepStmtHandle,
                            executedSqlDirectly);
                }

                param.skipValue(tdsReader, true);
                if (getStatementLogger().isLoggable(Level.FINER))
                    getStatementLogger().finer(toString() + ": Setting PreparedHandle:" + prepStmtHandle);

                return true;
            }
        }

        if (expectPrepStmtHandle || expectCursorOutParams) {
            TDSParser.parse(tdsReader, new PrepStmtExecOutParamHandler(this));
            return true;
        }

        return false;
    }

    /**
     * Sends the statement parameters by RPC.
     */
    void sendParamsByRPC(TDSWriter tdsWriter, Parameter[] params) throws SQLServerException {
        char[] cParamName;
        for (int index = 0; index < params.length; index++) {
            if (JDBCType.TVP == params[index].getJdbcType()) {
                cParamName = new char[10];
                int paramNameLen = SQLServerConnection.makeParamName(index, cParamName, 0, false);
                tdsWriter.writeByte((byte) paramNameLen);
                tdsWriter.writeString(new String(cParamName, 0, paramNameLen));
            }
            params[index].sendByRPC(tdsWriter, this);
        }
    }

    private void buildServerCursorPrepExecParams(TDSWriter tdsWriter) throws SQLServerException {
        if (getStatementLogger().isLoggable(java.util.logging.Level.FINE))
            getStatementLogger().fine(toString() + ": calling sp_cursorprepexec: PreparedHandle:"
                    + getPreparedStatementHandle() + ", SQL:" + preparedSQL);

        expectPrepStmtHandle = true;
        executedSqlDirectly = false;
        expectCursorOutParams = true;
        outParamIndexAdjustment = 7;

        tdsWriter.writeShort((short) 0xFFFF); // procedure name length -> use ProcIDs
        tdsWriter.writeShort(TDS.PROCID_SP_CURSORPREPEXEC);
        tdsWriter.writeByte((byte) 0); // RPC procedure option 1
        tdsWriter.writeByte((byte) 0); // RPC procedure option 2
        tdsWriter.sendEnclavePackage(preparedSQL, enclaveCEKs);

        // <prepared handle>
        // IN (reprepare): Old handle to unprepare before repreparing
        // OUT: The newly prepared handle
        tdsWriter.writeRPCInt(null, getPreparedStatementHandle(), true);
        resetPrepStmtHandle(false);

        // <cursor> OUT
        tdsWriter.writeRPCInt(null, 0, true); // cursor ID (OUTPUT)

        // <formal parameter defn> IN
        tdsWriter.writeRPCStringUnicode((preparedTypeDefinitions.length() > 0) ? preparedTypeDefinitions : null);

        // <stmt> IN
        tdsWriter.writeRPCStringUnicode(preparedSQL);

        // <scrollopt> IN
        // Note: we must strip out SCROLLOPT_PARAMETERIZED_STMT if we don't
        // actually have any parameters.
        tdsWriter.writeRPCInt(null, getResultSetScrollOpt()
                & ~((0 == preparedTypeDefinitions.length()) ? TDS.SCROLLOPT_PARAMETERIZED_STMT : 0), false);

        // <ccopt> IN
        tdsWriter.writeRPCInt(null, getResultSetCCOpt(), false);

        // <rowcount> OUT
        tdsWriter.writeRPCInt(null, 0, true);
    }

    private void buildPrepParams(TDSWriter tdsWriter) throws SQLServerException {
        if (getStatementLogger().isLoggable(java.util.logging.Level.FINE))
            getStatementLogger().fine(toString() + ": calling sp_prepare: PreparedHandle:"
                    + getPreparedStatementHandle() + ", SQL:" + preparedSQL);

        expectPrepStmtHandle = true;
        executedSqlDirectly = false;
        expectCursorOutParams = false;
        outParamIndexAdjustment = 4;

        tdsWriter.writeShort((short) 0xFFFF); // procedure name length -> use ProcIDs
        tdsWriter.writeShort(TDS.PROCID_SP_PREPARE);
        tdsWriter.writeByte((byte) 0);
        tdsWriter.writeByte((byte) 0);
        tdsWriter.sendEnclavePackage(preparedSQL, enclaveCEKs);

        tdsWriter.writeRPCInt(null, getPreparedStatementHandle(), true);
        resetPrepStmtHandle(false);

        tdsWriter.writeRPCStringUnicode((preparedTypeDefinitions.length() > 0) ? preparedTypeDefinitions : null);

        tdsWriter.writeRPCStringUnicode(preparedSQL);
        tdsWriter.writeRPCInt(null, 1, false);
    }

    private void buildPrepExecParams(TDSWriter tdsWriter) throws SQLServerException {
        if (getStatementLogger().isLoggable(java.util.logging.Level.FINE))
            getStatementLogger().fine(toString() + ": calling sp_prepexec: PreparedHandle:"
                    + getPreparedStatementHandle() + ", SQL:" + preparedSQL);

        expectPrepStmtHandle = true;
        executedSqlDirectly = true;
        expectCursorOutParams = false;
        outParamIndexAdjustment = 3;

        tdsWriter.writeShort((short) 0xFFFF); // procedure name length -> use ProcIDs
        tdsWriter.writeShort(TDS.PROCID_SP_PREPEXEC);
        tdsWriter.writeByte((byte) 0); // RPC procedure option 1
        tdsWriter.writeByte((byte) 0); // RPC procedure option 2
        tdsWriter.sendEnclavePackage(preparedSQL, enclaveCEKs);

        // <prepared handle>
        // IN (reprepare): Old handle to unprepare before repreparing
        // OUT: The newly prepared handle
        tdsWriter.writeRPCInt(null, getPreparedStatementHandle(), true);
        resetPrepStmtHandle(false);

        // <formal parameter defn> IN
        tdsWriter.writeRPCStringUnicode((preparedTypeDefinitions.length() > 0) ? preparedTypeDefinitions : null);

        // <stmt> IN
        tdsWriter.writeRPCStringUnicode(preparedSQL);
    }

    private void buildExecSQLParams(TDSWriter tdsWriter) throws SQLServerException {
        if (getStatementLogger().isLoggable(java.util.logging.Level.FINE))
            getStatementLogger().fine(toString() + ": calling sp_executesql: SQL:" + preparedSQL);

        expectPrepStmtHandle = false;
        executedSqlDirectly = true;
        expectCursorOutParams = false;
        outParamIndexAdjustment = 2;

        tdsWriter.writeShort((short) 0xFFFF); // procedure name length -> use ProcIDs
        tdsWriter.writeShort(TDS.PROCID_SP_EXECUTESQL);
        tdsWriter.writeByte((byte) 0); // RPC procedure option 1
        tdsWriter.writeByte((byte) 0); // RPC procedure option 2
        tdsWriter.sendEnclavePackage(preparedSQL, enclaveCEKs);

        // No handle used.
        resetPrepStmtHandle(false);

        // <stmt> IN
        tdsWriter.writeRPCStringUnicode(preparedSQL);

        // <formal parameter defn> IN
        if (preparedTypeDefinitions.length() > 0)
            tdsWriter.writeRPCStringUnicode(preparedTypeDefinitions);
    }

    private void buildServerCursorExecParams(TDSWriter tdsWriter) throws SQLServerException {
        if (getStatementLogger().isLoggable(java.util.logging.Level.FINE))
            getStatementLogger().fine(toString() + ": calling sp_cursorexecute: PreparedHandle:"
                    + getPreparedStatementHandle() + ", SQL:" + preparedSQL);

        expectPrepStmtHandle = false;
        executedSqlDirectly = false;
        expectCursorOutParams = true;
        outParamIndexAdjustment = 5;

        tdsWriter.writeShort((short) 0xFFFF); // procedure name length -> use ProcIDs
        tdsWriter.writeShort(TDS.PROCID_SP_CURSOREXECUTE);
        tdsWriter.writeByte((byte) 0); // RPC procedure option 1
        tdsWriter.writeByte((byte) 0); // RPC procedure option 2 */
        tdsWriter.sendEnclavePackage(preparedSQL, enclaveCEKs);

        // <handle> IN
        assert hasPreparedStatementHandle();
        tdsWriter.writeRPCInt(null, getPreparedStatementHandle(), false);

        // <cursor> OUT
        tdsWriter.writeRPCInt(null, 0, true);

        // <scrollopt> IN
        tdsWriter.writeRPCInt(null, getResultSetScrollOpt() & ~TDS.SCROLLOPT_PARAMETERIZED_STMT, false);

        // <ccopt> IN
        tdsWriter.writeRPCInt(null, getResultSetCCOpt(), false);

        // <rowcount> OUT
        tdsWriter.writeRPCInt(null, 0, true);
    }

    private void buildExecParams(TDSWriter tdsWriter) throws SQLServerException {
        if (getStatementLogger().isLoggable(java.util.logging.Level.FINE))
            getStatementLogger().fine(toString() + ": calling sp_execute: PreparedHandle:"
                    + getPreparedStatementHandle() + ", SQL:" + preparedSQL);

        expectPrepStmtHandle = false;
        executedSqlDirectly = true;
        expectCursorOutParams = false;
        outParamIndexAdjustment = 1;

        tdsWriter.writeShort((short) 0xFFFF); // procedure name length -> use ProcIDs
        tdsWriter.writeShort(TDS.PROCID_SP_EXECUTE);
        tdsWriter.writeByte((byte) 0); // RPC procedure option 1
        tdsWriter.writeByte((byte) 0); // RPC procedure option 2 */
        tdsWriter.sendEnclavePackage(preparedSQL, enclaveCEKs);

        // <handle> IN
        assert hasPreparedStatementHandle();
        tdsWriter.writeRPCInt(null, getPreparedStatementHandle(), false);
    }

    private void getParameterEncryptionMetadata(Parameter[] params) throws SQLServerException {
        /*
         * The parameter list is created from the data types provided by the user for the parameters. the data types do
         * not need to be the same as in the table definition. Also, when string is sent to an int field, the parameter
         * is defined as nvarchar(<size of string>). Same for varchar datatypes, exact length is used.
         */
        assert connection != null : "Connection should not be null";

        try (Statement stmt = connection.prepareCall("exec sp_describe_parameter_encryption ?,?")) {
            if (getStatementLogger().isLoggable(java.util.logging.Level.FINE)) {
                getStatementLogger().fine(
                        "Calling stored procedure sp_describe_parameter_encryption to get parameter encryption information.");
            }

            // pass registered custom provider to stmt
            if (this.hasColumnEncryptionKeyStoreProvidersRegistered()) {
                ((SQLServerCallableStatement) stmt).registerColumnEncryptionKeyStoreProvidersOnStatement(
                        this.statementColumnEncryptionKeyStoreProviders);
            }

            ((SQLServerCallableStatement) stmt).isInternalEncryptionQuery = true;
            ((SQLServerCallableStatement) stmt).setNString(1, preparedSQL);
            ((SQLServerCallableStatement) stmt).setNString(2, preparedTypeDefinitions);
            try (ResultSet rs = ((SQLServerCallableStatement) stmt).executeQueryInternal()) {
                if (null == rs) {
                    // No results. Meaning no parameter.
                    // Should never happen.
                    return;
                }

                Map<Integer, CekTableEntry> cekList = new HashMap<>();
                CekTableEntry cekEntry = null;
                while (rs.next()) {
                    int currentOrdinal = rs.getInt(DescribeParameterEncryptionResultSet1.KEYORDINAL.value());
                    if (!cekList.containsKey(currentOrdinal)) {
                        cekEntry = new CekTableEntry(currentOrdinal);
                        cekList.put(cekEntry.ordinal, cekEntry);
                    } else {
                        cekEntry = cekList.get(currentOrdinal);
                    }
                    cekEntry.add(rs.getBytes(DescribeParameterEncryptionResultSet1.ENCRYPTEDKEY.value()),
                            rs.getInt(DescribeParameterEncryptionResultSet1.DBID.value()),
                            rs.getInt(DescribeParameterEncryptionResultSet1.KEYID.value()),
                            rs.getInt(DescribeParameterEncryptionResultSet1.KEYVERSION.value()),
                            rs.getBytes(DescribeParameterEncryptionResultSet1.KEYMDVERSION.value()),
                            rs.getString(DescribeParameterEncryptionResultSet1.KEYPATH.value()),
                            rs.getString(DescribeParameterEncryptionResultSet1.PROVIDERNAME.value()),
                            rs.getString(DescribeParameterEncryptionResultSet1.KEYENCRYPTIONALGORITHM.value()));
                }
                if (getStatementLogger().isLoggable(java.util.logging.Level.FINE)) {
                    getStatementLogger().fine("Matadata of CEKs is retrieved.");
                }

                // Process the second resultset.
                if (!stmt.getMoreResults()) {
                    throw new SQLServerException(this,
                            SQLServerException.getErrString("R_UnexpectedDescribeParamFormat"), null, 0, false);
                }

                // Parameter count in the result set.
                int paramCount = 0;
                try (ResultSet secondRs = stmt.getResultSet()) {
                    while (secondRs.next()) {
                        paramCount++;
                        String paramName = secondRs
                                .getString(DescribeParameterEncryptionResultSet2.PARAMETERNAME.value());
                        int paramIndex = parameterNames.indexOf(paramName);
                        int cekOrdinal = secondRs
                                .getInt(DescribeParameterEncryptionResultSet2.COLUMNENCRYPTIONKEYORDINAL.value());
                        cekEntry = cekList.get(cekOrdinal);

                        // cekEntry will be null if none of the parameters are encrypted.
                        if ((null != cekEntry) && (cekList.size() < cekOrdinal)) {
                            MessageFormat form = new MessageFormat(
                                    SQLServerException.getErrString("R_InvalidEncryptionKeyOrdinal"));
                            Object[] msgArgs = {cekOrdinal, cekEntry.getSize()};
                            throw new SQLServerException(this, form.format(msgArgs), null, 0, false);
                        }
                        SQLServerEncryptionType encType = SQLServerEncryptionType.of((byte) secondRs
                                .getInt(DescribeParameterEncryptionResultSet2.COLUMNENCRYPTIONTYPE.value()));
                        if (SQLServerEncryptionType.PLAINTEXT != encType) {
                            params[paramIndex].cryptoMeta = new CryptoMetadata(cekEntry, (short) cekOrdinal,
                                    (byte) secondRs.getInt(
                                            DescribeParameterEncryptionResultSet2.COLUMNENCRYPTIONALGORITHM.value()),
                                    null, encType.value, (byte) secondRs.getInt(
                                            DescribeParameterEncryptionResultSet2.NORMALIZATIONRULEVERSION.value()));

                            SQLServerStatement statement = (SQLServerStatement) stmt;
                            // Decrypt the symmetric key.(This will also validate and throw if needed).
                            SQLServerSecurityUtility.decryptSymmetricKey(params[paramIndex].cryptoMeta, connection,
                                    statement);
                        } else {
                            if (params[paramIndex].getForceEncryption()) {
                                MessageFormat form = new MessageFormat(SQLServerException
                                        .getErrString("R_ForceEncryptionTrue_HonorAETrue_UnencryptedColumn"));
                                Object[] msgArgs = {userSQL, paramIndex + 1};
                                SQLServerException.makeFromDriverError(connection, this, form.format(msgArgs), null,
                                        true);
                            }
                        }
                    }
                    if (getStatementLogger().isLoggable(java.util.logging.Level.FINE)) {
                        getStatementLogger().fine("Parameter encryption metadata is set.");
                    }
                }

                if (paramCount != params.length) {
                    // Encryption metadata wasn't sent by the server.
                    // We expect the metadata to be sent for all the parameters in the original
                    // sp_describe_parameter_encryption.
                    // For parameters that don't need encryption, the encryption type is set to plaintext.
                    MessageFormat form = new MessageFormat(
                            SQLServerException.getErrString("R_MissingParamEncryptionMetadata"));
                    Object[] msgArgs = {userSQL};
                    throw new SQLServerException(this, form.format(msgArgs), null, 0, false);
                }
            }
        } catch (SQLException e) {
            if (e instanceof SQLServerException) {
                throw (SQLServerException) e;
            } else {
                throw new SQLServerException(SQLServerException.getErrString("R_UnableRetrieveParameterMetadata"), null,
                        0, e);
            }
        }

        connection.resetCurrentCommand();
    }

    /**
     * Manages re-using cached handles.
     */
    private boolean reuseCachedHandle(boolean hasNewTypeDefinitions, boolean discardCurrentCacheItem) {
        // No re-use of caching for cursorable statements (statements that WILL use sp_cursor*)
        if (isCursorable(executeMethod))
            return false;

        // No caching when using direct SQL execution (prepareMethod=none or
        // prepareMethod=scopeTempTablesToConnection with temp table operations
        // detected) or an unprepared RPC for a stored procedure call
        if (isDirectSqlExecution || useUnpreparedRpc) {
            return false;
        }

        // If current cache items needs to be discarded or New type definitions found with existing cached handle
        // reference then deregister cached
        // handle.
        if (discardCurrentCacheItem || hasNewTypeDefinitions) {
            if (null != cachedPreparedStatementHandle && (discardCurrentCacheItem
                    || (hasPreparedStatementHandle() && prepStmtHandle == cachedPreparedStatementHandle.getHandle()))) {
                cachedPreparedStatementHandle.removeReference();
            }

            // Make sure the cached handle does not get re-used more if it should be discarded
            resetPrepStmtHandle(discardCurrentCacheItem);
            cachedPreparedStatementHandle = null;
            if (discardCurrentCacheItem)
                return false;
        }

        // Check pooling before allocating a lookup key, but only after releasing or invalidating the old handle.
        if (null == cachedPreparedStatementHandle && connection.isStatementPoolingEnabled()) {
            PreparedStatementHandle cachedHandle = connection
                    .getCachedPreparedStatementHandle(new CityHash128Key(preparedSQL, preparedTypeDefinitions));
            // If handle was found then re-use, only if AE is not on and is not a batch query with new type definitions
            // (We shouldn't reuse handle
            // if it is batch query and has new type definition, or if it is on, make sure encryptionMetadataIsRetrieved
            // is retrieved.
            if ((null != cachedHandle)
                    && (!connection.isColumnEncryptionSettingEnabled()
                            || (connection.isColumnEncryptionSettingEnabled() && encryptionMetadataIsRetrieved))
                    && cachedHandle.tryAddReference()) {
                setPreparedStatementHandle(cachedHandle.getHandle());
                cachedPreparedStatementHandle = cachedHandle;
                return true;
            }
        }
        return false;
    }

    /**
     * enclave CEKs
     */
    private ArrayList<byte[]> enclaveCEKs;

    // Pre-compiled regex pattern for temporary table detection (performance
    // optimization)
    // This pattern uses alternation to:
    // 1. Match and skip string literals ('...' including escaped quotes '')
    // 2. Capture actual temp table operations in group 1
    // Matches valid SQL Server local temp table operations (excluding global temp
    // tables with ##):
    // - CREATE TABLE #temp (local temp table - single #)
    // - SELECT ... INTO #temp (local temp table - single #)
    // Excludes: CREATE TABLE ##temp (global temp tables - double ##)
    // Note: SQL Server does NOT support CREATE TEMP/TEMPORARY/GLOBAL TABLE keywords
    private static final java.util.regex.Pattern TEMP_TABLE_PATTERN = java.util.regex.Pattern.compile(
            "'(?:''|[^'])*'" + // Match string literals (to skip them)
                    "|" +
                    "(\\b(?:" + // Group 1: Actual temp table patterns
                    "create\\s+table\\s+(?:#(?!#)\\w+|\\[#(?!#)[^\\]]+\\])" + "|" + // CREATE TABLE #temp (not ##)
                    "select\\b[^;]*?\\binto\\s+(?:#(?!#)\\w+|\\[#(?!#)[^\\]]+\\])" + // SELECT INTO #temp (not ##)
                    "))",
                    java.util.regex.Pattern.CASE_INSENSITIVE);

    /**
     * Detects if the SQL statement contains temporary table operations.
     * This method uses a pre-compiled regex pattern that skips string literals
     * to avoid false positives (e.g., 'CREATE TABLE #temp' inside a string).
     * 
     * @param sql The SQL statement to analyze
     * @return true if temporary table operations are detected, false otherwise
     */
    boolean containsTemporaryTableOperations(String sql) {
        if (sql == null || sql.length() == 0) {
            return false;
        }

        // Fast check for any # character - early exit if no temp table markers
        if (sql.indexOf('#') == -1) {
            return false;
        }

        // Use pre-compiled pattern that skips string literals and captures temp table
        // operations
        java.util.regex.Matcher matcher = TEMP_TABLE_PATTERN.matcher(sql);
        while (matcher.find()) {
            // If group 1 matched (temp table pattern, not string literal), return true
            if (matcher.group(1) != null) {
                return true;
            }
            // Otherwise it was a string literal match - continue looking
        }
        return false;
    }

    /**
     * Called when executing a statement directly failed. If the failure is the rejection of a parameter that cannot be
     * inlined as a literal (see checkDirectSqlParameter), and nothing has been sent yet, the statement is switched to an
     * unprepared sp_executesql RPC, which sends every parameter with a typed value, and the caller runs it again. The
     * switch lasts for the life of the statement, regardless of temporary-table operations. Local temporary tables
     * created by the SQL have RPC scope and are dropped when the RPC ends; existing connection-scoped tables remain
     * accessible.
     * Parameter types and encoding conversions are restored once at this transition, for both the current bindings
     * and any queued batch entries, before rebuilding RPC parameter definitions.
     *
     * @return true if the statement was switched and must be executed again, false if the exception must be thrown
     * @throws SQLServerException
     *         if a parameter cannot be restored for RPC execution
     */
    private boolean retryRejectedDirectSqlAsRpc() throws SQLServerException {
        boolean rejected = directSqlParameterRejected;
        directSqlParameterRejected = false;
        if (!rejected || !isDirectSqlExecution) {
            return false;
        }

        restoreRpcTypes(inOutParam);
        if (null != batchParamValues) {
            for (Parameter[] params : batchParamValues) {
                restoreRpcTypes(params);
            }
        }
        isDirectSqlExecution = false;
        useUnpreparedRpc = true;
        return true;
    }

    private void restoreRpcTypes(Parameter[] params) throws SQLServerException {
        for (Parameter param : params) {
            param.restoreRpcType(connection);
        }
    }

    /**
     * Checks that a parameter can be inlined as a literal in a direct SQL batch. Output parameters, table-valued
     * parameters, streams and SQLXML values cannot. The exception is caught by doExecutePreparedStatement, which then
     * sends the statement as an unprepared RPC, see retryRejectedDirectSqlAsRpc(). Procedure calls are not executed
     * directly, so they are not affected.
     *
     * @param param
     *        the parameter, may be null
     * @param index
     *        the zero-based parameter index
     * @throws SQLServerException
     *         if the parameter cannot be inlined
     */
    private void checkDirectSqlParameter(Parameter param, int index) throws SQLServerException {
        if (null == param) {
            return;
        }
        String unsupportedType = null;
        if (param.isOutput()) {
            unsupportedType = "OUT";
        } else if (JDBCType.TVP == param.getJdbcType()) {
            unsupportedType = "TVP";
        } else {
            DTV inputDTV = param.getInputDTV();
            if (null != inputDTV && null != inputDTV.getSetterValue()) {
                JavaType javaType = inputDTV.getJavaType();
                if (JavaType.INPUTSTREAM == javaType || JavaType.READER == javaType || JavaType.SQLXML == javaType) {
                    unsupportedType = javaType.toString();
                } else if (isSubnormal(inputDTV.getSetterValue())) {
                    // SQL Server rounds a float literal below Double.MIN_NORMAL, such as 4.9E-324, to 0. The value is
                    // rejected instead of being silently changed.
                    unsupportedType = "subnormal Double";
                }
            }
        }
        if (null != unsupportedType) {
            directSqlParameterRejected = true;
            // The existing "{0} is not supported." message is used, so no new localized resource is needed.
            MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_featureNotSupported"));
            SQLServerException.makeFromDriverError(connection, this,
                    form.format(new Object[] {"Parameter number " + (index + 1) + " of type " + unsupportedType
                            + " when the statement is executed directly (prepareMethod=none, or"
                            + " scopeTempTablesToConnection with temporary tables)"}),
                    null, false);
        }
    }

    /** Returns whether the value is a non-zero Double smaller in magnitude than Double.MIN_NORMAL. */
    private static boolean isSubnormal(Object value) {
        if (!(value instanceof Double)) {
            return false;
        }
        double d = Math.abs((Double) value);
        return d > 0 && d < Double.MIN_NORMAL;
    }

    /**
     * Returns whether the SQL text calls a stored procedure, either with an EXEC or EXECUTE statement anywhere in it,
     * for example SET NOCOUNT ON; EXEC p ?, or by naming the procedure as the first statement without EXEC, for
     * example dbo.p ?. Quoted text, quoted identifiers and comments (which may be nested) are skipped, and only the
     * whole words EXEC and EXECUTE count, so exec_count, @exec and [EXEC] do not. EXECUTE AS is a context switch, not
     * a procedure call. A GRANT EXECUTE permission statement is reported as a call; such a statement is simply sent
     * as an RPC.
     * <p>
     * If the scan fails with an unexpected error, the text is reported as a procedure call. The statement is then sent
     * as an RPC through sp_executesql, which runs any SQL text with typed parameters, instead of as a direct SQL batch
     * in which literal values could break a procedure call.
     *
     * @param sql
     *        the SQL text
     * @return true if the SQL text calls a stored procedure
     */
    static boolean containsProcedureCall(String sql) {
        try {
            return scanForProcedureCall(blankCommentsAndQuotedText(sql));
        } catch (Exception e) {
            // Fail safe: sp_executesql handles any statement, while literal substitution breaks procedure calls.
            if (loggerExternal.isLoggable(Level.FINE)) {
                loggerExternal.fine("Could not scan the SQL text for a procedure call, so it is sent as an RPC: " + e);
            }
            return true;
        }
    }

    /**
     * Scans SQL text for a procedure call; see {@link #containsProcedureCall(String)}. The text must already be
     * blanked by {@link #blankCommentsAndQuotedText(CharSequence)}, so comments are white space, each quoted string is
     * a single {@code '} and each quoted identifier is a single {@code "}.
     */
    private static boolean scanForProcedureCall(String sql) {
        int len = sql.length();
        int i = 0;
        boolean afterExec = false; // the last token was EXEC or EXECUTE; the next one decides if it is a call
        boolean atStart = true; // no token has been read yet
        boolean afterCreate = false; // the batch starts with CREATE or ALTER; the next words say what is created
        while (i < len) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
            } else if ('\'' == c || '"' == c) {
                // A quoted identifier that starts the batch is a procedure name without EXEC.
                if (afterExec || (atStart && '"' == c)) {
                    return true;
                }
                atStart = false;
                afterCreate = false;
                i++;
            } else {
                int start = i;
                while (i < len && isIdentifierPart(sql.codePointAt(i))) {
                    i += Character.charCount(sql.codePointAt(i));
                }
                if (i == start) { // an operator or punctuation character, not a word
                    if (afterExec) {
                        return true;
                    }
                    atStart = false;
                    afterCreate = false;
                    i++;
                } else {
                    int length = i - start;
                    if (afterExec && !(2 == length && sql.regionMatches(true, start, "AS", 0, 2))) {
                        return true;
                    }
                    if (atStart || afterCreate) {
                        String word = sql.substring(start, i).toUpperCase(Locale.ENGLISH);
                        if (afterCreate && ("PROC".equals(word) || "PROCEDURE".equals(word) || "FUNCTION".equals(word)
                                || "TRIGGER".equals(word))) {
                            return false; // the rest of the batch is a module body, which runs later
                        }
                        afterCreate = atStart ? ("CREATE".equals(word) || "ALTER".equals(word))
                                              : ("OR".equals(word) || "ALTER".equals(word));
                        if (atStart && (Character.isLetter(c) || '_' == c || '#' == c)
                                && !Util.TSQL_STATEMENT_KEYWORDS.contains(word)) {
                            int next = i;
                            while (next < len && Character.isWhitespace(sql.charAt(next))) {
                                next++;
                            }
                            if (next >= len || ':' != sql.charAt(next)) {
                                return true;
                            }
                            i = next + 1; // a label, the statement after it starts the batch
                            continue;
                        }
                    }
                    atStart = false;
                    afterExec = (4 == length && sql.regionMatches(true, start, "EXEC", 0, 4))
                            || (7 == length && sql.regionMatches(true, start, "EXECUTE", 0, 7));
                }
            }
        }
        return afterExec;
    }

    /**
     * Returns whether a character continues a T-SQL identifier: a letter, a digit, a combining mark, or one of
     * {@code _ @ # $}. This matches the pattern used to find RAISERROR, so EXEC followed by a combining mark is a longer
     * identifier, not the EXEC keyword.
     */
    private static boolean isIdentifierPart(int codePoint) {
        if (Character.isLetterOrDigit(codePoint) || "_@#$".indexOf(codePoint) >= 0) {
            return true;
        }
        int type = Character.getType(codePoint);
        return Character.NON_SPACING_MARK == type || Character.COMBINING_SPACING_MARK == type
                || Character.ENCLOSING_MARK == type;
    }

    private boolean doPrepExec(TDSWriter tdsWriter, Parameter[] params, boolean hasNewTypeDefinitions,
            boolean hasExistingTypeDefinitions, TDSCommand command) throws SQLServerException {

        // Reset isPrepExecUsed to default before determining execution path
        isPrepExecUsed = false;
        isExecuteSqlUsed = false;

        boolean needsPrepare = (hasNewTypeDefinitions && hasExistingTypeDefinitions) || !hasPreparedStatementHandle();

        // For prepareMethod=none or scopeTempTablesToConnection with temp tables,
        // isDirectSqlExecution was set in constructor - use direct SQL
        if (isDirectSqlExecution) {
            // Build direct SQL using enhanced replaceParameterMarkersWithValues with direct values
            String directSQL = replaceParameterMarkersWithValues(userSQL, userSQLParamPositions, params, false);
            // The prepared path appends this query so getGeneratedKeys() has a result set; so does the direct path. The
            // line break ends a trailing line comment in the user's SQL.
            if (bRequestedGeneratedKeys)
                directSQL = directSQL + "\n" + IDENTITY_QUERY;
            tdsWriter.writeString(directSQL);

            expectPrepStmtHandle = false;
            executedSqlDirectly = true;
            expectCursorOutParams = false;
            outParamIndexAdjustment = 0;
            resetPrepStmtHandle(false);

            return false; // No preparation needed
        }

        // A stored procedure call under prepareMethod=none is sent as an unprepared sp_executesql RPC with typed
        // parameters. No server handle is created or cached. In a batch nothing has to be read back before the next
        // entry, so the entries are combined into one request.
        if (useUnpreparedRpc) {
            isExecuteSqlUsed = true;
            buildExecSQLParams(tdsWriter);
            sendParamsByRPC(tdsWriter, params);
            return !(command instanceof PrepStmtBatchExecCmd);
        }
        if (isCursorable(executeMethod)) {
            if (needsPrepare)
                buildServerCursorPrepExecParams(tdsWriter);
            else
                buildServerCursorExecParams(tdsWriter);
        } else {
            // Move overhead of needing to do prepare & unprepare to only use cases that need more than one execution.
            // First execution, use sp_executesql, optimizing for assumption we will not re-use statement.
            if (needsPrepare && !connection.getEnablePrepareOnFirstPreparedStatementCall() && !isExecutedAtLeastOnce) {
                buildExecSQLParams(tdsWriter);
                isExecutedAtLeastOnce = true;
                isPrepExecUsed = false;
                isExecuteSqlUsed = true;
            } else if (needsPrepare) { // Second execution, use prepared statements since we seem to be re-using it.
                if (usePrepExec) { // If true, we're using sp_prepexec.
                    buildPrepExecParams(tdsWriter);
                    isPrepExecUsed = true;
                } else { // Otherwise, we're using sp_prepare instead of sp_prepexec.
                    isSpPrepareExecuted = true;
                    isPrepExecUsed = false;
                    // If we're preparing for a statement in a batch we just need to call sp_prepare because in the
                    // "batching" code it will start another tds request to execute the statement after preparing.
                    if (executeMethod == EXECUTE_BATCH) {
                        buildPrepParams(tdsWriter);
                        return needsPrepare;
                    } else { // Otherwise, if it is not a batch query, then prepare and start new TDS request to execute
                             // the statement.
                        isSpPrepareExecuted = false;
                        doPrep(tdsWriter, command);
                        command.startRequest(TDS.PKT_RPC);
                        buildExecParams(tdsWriter);
                    }
                }
            } else {
                buildExecParams(tdsWriter);
                isPrepExecUsed = false;
            }
        }

        sendParamsByRPC(tdsWriter, params);

        return needsPrepare;
    }

    /**
     * Executes sp_prepare to prepare a parameterized statement and sets the prepared statement handle
     *
     * @param tdsWriter
     *        TDS writer to write sp_prepare params to
     * @throws SQLServerException
     */
    private void doPrep(TDSWriter tdsWriter, TDSCommand command) throws SQLServerException {
        buildPrepParams(tdsWriter);

        // End request build time tracking before sending to server
        endCreationToFirstPacketTracking();

        // Track sp_prepare execution time
        try (PerformanceLog.Scope prepareScope = PerformanceLog.createScope(
                PerformanceLog.perfLoggerStatement,
                connection,
                getStatementID(),
                this,
                userSQL,
                PerformanceActivity.STATEMENT_PREPARE)) {

            try {
                startFirstPacketToFirstResponseTracking();
                try {
                    ensureExecuteResultsReader(command.startResponse(getIsResponseBufferingAdaptive()));
                } catch (SQLServerException e) {
                    recordFirstResponseFailure(e);
                    throw e;
                } finally {
                    endFirstPacketToFirstResponseTracking();
                }
                command.processResponse(resultsReader());
            } catch (SQLServerException e) {
                prepareScope.setException(e);
                throw e;
            }
        }
    }

    @Override
    public final java.sql.ResultSetMetaData getMetaData() throws SQLServerException, SQLTimeoutException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "getMetaData");
        }
        checkClosed();
        boolean rsclosed = false;
        java.sql.ResultSetMetaData rsmd = null;
        try {
            // if the result is closed, cant get the metadata from it.
            if (resultSet != null)
                resultSet.checkClosed();
        } catch (SQLServerException e) {
            rsclosed = true;
        }
        if (resultSet == null || rsclosed) {
            SQLServerResultSet emptyResultSet = buildExecuteMetaData();
            if (null != emptyResultSet)
                rsmd = emptyResultSet.getMetaData();
        } else {
            rsmd = resultSet.getMetaData();
        }
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "getMetaData", rsmd);
        }
        return rsmd;
    }

    /**
     * Returns meta data for the statement before executing it. This is called in cases where the driver needs the meta
     * data prior to executing the statement.
     * 
     * @throws SQLServerException
     * @return the result set containing the meta data
     */
    private SQLServerResultSet buildExecuteMetaData() throws SQLServerException, SQLTimeoutException {
        String fmtSQL = userSQL;

        if (null != internalStmt) {
            internalStmt.close();
            internalStmt = null;
        }
        SQLServerResultSet emptyResultSet = null;
        try {
            internalStmt = (SQLServerStatement) connection.createStatement();
            emptyResultSet = internalStmt.executeQueryInternal("set fmtonly on " + fmtSQL + "\nset fmtonly off");
        } catch (SQLServerException sqle) {
            // Ignore empty result set errors, otherwise propagate the server error.
            if (!sqle.getMessage().equals(SQLServerException.getErrString("R_noResultset"))) {
                //try by replacing ? characters in case that was an issue 
                       try {
                          fmtSQL = replaceMarkerWithNull(fmtSQL);
                          if (null != internalStmt) {
                              internalStmt.close();
                              internalStmt = null;
                          }
                          internalStmt = (SQLServerStatement) connection.createStatement();
                          emptyResultSet = internalStmt.executeQueryInternal("set fmtonly on " + fmtSQL + "\nset fmtonly off");
                       } catch (SQLServerException ex) {
                          // Ignore empty result set errors, otherwise propagate the server error.
                          if (!ex.getMessage().equals(SQLServerException.getErrString("R_noResultset"))) {
                             throw ex;
                          }
               }
            }
        }
        return emptyResultSet;
    }

    /* -------------- JDBC API Implementation ------------------ */

    /**
     * Sets the parameter value for a statement.
     *
     * @param index
     *        The index of the parameter to set starting at 1.
     * @return A reference the to Parameter object created or referenced.
     * @exception SQLServerException
     *            The index specified was outside the number of parameters for the statement.
     */
    final Parameter setterGetParam(int index) throws SQLServerException {
        if (index < 1 || index > inOutParam.length) {
            MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_indexOutOfRange"));
            Object[] msgArgs = {index};
            SQLServerException.makeFromDriverError(connection, this, form.format(msgArgs), "07009", false);
        }

        return inOutParam[index - 1];
    }

    final void setValue(int parameterIndex, JDBCType jdbcType, Object value, JavaType javaType,
            String tvpName) throws SQLServerException {
        setterGetParam(parameterIndex).setValue(jdbcType, value, javaType, null, null, null, null, connection, false,
                stmtColumnEncriptionSetting, parameterIndex, userSQL, tvpName, isDirectSqlExecution);
    }

    final void setValue(int parameterIndex, JDBCType jdbcType, Object value, JavaType javaType,
            boolean forceEncrypt) throws SQLServerException {
        setterGetParam(parameterIndex).setValue(jdbcType, value, javaType, null, null, null, null, connection,
                forceEncrypt, stmtColumnEncriptionSetting, parameterIndex, userSQL, null, isDirectSqlExecution);
    }

    final void setValue(int parameterIndex, JDBCType jdbcType, Object value, JavaType javaType, Integer precision,
            Integer scale, boolean forceEncrypt) throws SQLServerException {
        setterGetParam(parameterIndex).setValue(jdbcType, value, javaType, null, null, precision, scale, connection,
                forceEncrypt, stmtColumnEncriptionSetting, parameterIndex, userSQL, null, isDirectSqlExecution);
    }

    final void setValue(int parameterIndex, JDBCType jdbcType, Object value, JavaType javaType, Calendar cal,
            boolean forceEncrypt) throws SQLServerException {
        setterGetParam(parameterIndex).setValue(jdbcType, value, javaType, null, cal, null, null, connection,
                forceEncrypt, stmtColumnEncriptionSetting, parameterIndex, userSQL, null, isDirectSqlExecution);
    }

    final void setStream(int parameterIndex, StreamType streamType, Object streamValue, JavaType javaType,
            long length) throws SQLServerException {
        setterGetParam(parameterIndex).setValue(streamType.getJDBCType(), streamValue, javaType,
                new StreamSetterArgs(streamType, length), null, null, null, connection, false,
                stmtColumnEncriptionSetting, parameterIndex, userSQL, null, isDirectSqlExecution);
    }

    final void setSQLXMLInternal(int parameterIndex, SQLXML value) throws SQLServerException {
        setterGetParam(parameterIndex).setValue(JDBCType.SQLXML, value, JavaType.SQLXML,
                new StreamSetterArgs(StreamType.SQLXML, DataTypes.UNKNOWN_STREAM_LENGTH), null, null, null, connection,
                false, stmtColumnEncriptionSetting, parameterIndex, userSQL, null, isDirectSqlExecution);
    }

    @Override
    public final void setAsciiStream(int parameterIndex, InputStream x) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setAsciiStream", new Object[] {parameterIndex, x});
        checkClosed();
        setStream(parameterIndex, StreamType.ASCII, x, JavaType.INPUTSTREAM, DataTypes.UNKNOWN_STREAM_LENGTH);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setAsciiStream");
        }
    }

    @Override
    public final void setAsciiStream(int n, java.io.InputStream x, int length) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setAsciiStream", new Object[] {n, x, length});
        checkClosed();
        setStream(n, StreamType.ASCII, x, JavaType.INPUTSTREAM, length);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setAsciiStream");
        }
    }

    @Override
    public final void setAsciiStream(int parameterIndex, InputStream x, long length) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setAsciiStream", new Object[] {parameterIndex, x, length});
        checkClosed();
        setStream(parameterIndex, StreamType.ASCII, x, JavaType.INPUTSTREAM, length);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setAsciiStream");
        }
    }

    @Override
    public final void setBigDecimal(int parameterIndex, BigDecimal x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBigDecimal", new Object[] {parameterIndex, x});
        checkClosed();
        setValue(parameterIndex, JDBCType.DECIMAL, x, JavaType.BIGDECIMAL, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBigDecimal");
        }
    }

    @Override
    public final void setBigDecimal(int parameterIndex, BigDecimal x, int precision,
            int scale) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBigDecimal",
                    new Object[] {parameterIndex, x, precision, scale});
        checkClosed();
        setValue(parameterIndex, JDBCType.DECIMAL, x, JavaType.BIGDECIMAL, precision, scale, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBigDecimal");
        }
    }

    @Override
    public final void setBigDecimal(int parameterIndex, BigDecimal x, int precision, int scale,
            boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBigDecimal",
                    new Object[] {parameterIndex, x, precision, scale, forceEncrypt});
        checkClosed();
        setValue(parameterIndex, JDBCType.DECIMAL, x, JavaType.BIGDECIMAL, precision, scale, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBigDecimal");
        }
    }

    @Override
    public final void setMoney(int n, BigDecimal x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setMoney", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.MONEY, x, JavaType.BIGDECIMAL, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setMoney");
        }
    }

    @Override
    public final void setMoney(int n, BigDecimal x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setMoney", new Object[] {n, x, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.MONEY, x, JavaType.BIGDECIMAL, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setMoney");
        }
    }

    @Override
    public final void setSmallMoney(int n, BigDecimal x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setSmallMoney", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.SMALLMONEY, x, JavaType.BIGDECIMAL, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setSmallMoney");
        }
    }

    @Override
    public final void setSmallMoney(int n, BigDecimal x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setSmallMoney", new Object[] {n, x, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.SMALLMONEY, x, JavaType.BIGDECIMAL, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setSmallMoney");
        }
    }

    @Override
    public final void setBinaryStream(int parameterIndex, InputStream x) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBinaryStream", new Object[] {parameterIndex, x});
        checkClosed();
        setStream(parameterIndex, StreamType.BINARY, x, JavaType.INPUTSTREAM, DataTypes.UNKNOWN_STREAM_LENGTH);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBinaryStream");
        }
    }

    @Override
    public final void setBinaryStream(int n, java.io.InputStream x, int length) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBinaryStream", new Object[] {n, x, length});
        checkClosed();
        setStream(n, StreamType.BINARY, x, JavaType.INPUTSTREAM, length);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBinaryStream");
        }
    }

    @Override
    public final void setBinaryStream(int parameterIndex, InputStream x, long length) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBinaryStream", new Object[] {parameterIndex, x, length});
        checkClosed();
        setStream(parameterIndex, StreamType.BINARY, x, JavaType.INPUTSTREAM, length);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBinaryStream");
        }
    }

    @Override
    public final void setBoolean(int n, boolean x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBoolean", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.BIT, x, JavaType.BOOLEAN, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBoolean");
        }
    }

    @Override
    public final void setBoolean(int n, boolean x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBoolean", new Object[] {n, x, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.BIT, x, JavaType.BOOLEAN, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBoolean");
        }
    }

    @Override
    public final void setByte(int n, byte x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setByte", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.TINYINT, x, JavaType.BYTE, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setByte");
        }
    }

    @Override
    public final void setByte(int n, byte x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setByte", new Object[] {n, x, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.TINYINT, x, JavaType.BYTE, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setByte");
        }
    }

    @Override
    public final void setBytes(int n, byte[] x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBytes", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.BINARY, x, JavaType.BYTEARRAY, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBytes");
        }
    }

    @Override
    public final void setBytes(int n, byte[] x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBytes", new Object[] {n, x, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.BINARY, x, JavaType.BYTEARRAY, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBytes");
        }
    }

    @Override
    public final void setUniqueIdentifier(int index, String guid) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setUniqueIdentifier", new Object[] {index, guid});
        checkClosed();
        setValue(index, JDBCType.GUID, guid, JavaType.STRING, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setUniqueIdentifier");
        }
    }

    @Override
    public final void setUniqueIdentifier(int index, String guid, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setUniqueIdentifier",
                    new Object[] {index, guid, forceEncrypt});
        checkClosed();
        setValue(index, JDBCType.GUID, guid, JavaType.STRING, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setUniqueIdentifier");
        }
    }

    @Override
    public final void setDouble(int n, double x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setDouble", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.DOUBLE, x, JavaType.DOUBLE, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setDouble");
        }
    }

    @Override
    public final void setDouble(int n, double x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setDouble", new Object[] {n, x, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.DOUBLE, x, JavaType.DOUBLE, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setDouble");
        }
    }

    @Override
    public final void setFloat(int n, float x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setFloat", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.REAL, x, JavaType.FLOAT, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setFloat");
        }
    }

    @Override
    public final void setFloat(int n, float x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setFloat", new Object[] {n, x, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.REAL, x, JavaType.FLOAT, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setFloat");
        }
    }

    @Override
    public final void setGeometry(int n, Geometry x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setGeometry", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.GEOMETRY, x, JavaType.STRING, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setGeometry");
        }
    }

    @Override
    public final void setGeography(int n, Geography x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setGeography", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.GEOGRAPHY, x, JavaType.STRING, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setGeography");
        }
    }

    @Override
    public final void setInt(int n, int value) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setInt", new Object[] {n, value});
        checkClosed();
        setValue(n, JDBCType.INTEGER, value, JavaType.INTEGER, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setInt");
        }
    }

    @Override
    public final void setInt(int n, int value, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setInt", new Object[] {n, value, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.INTEGER, value, JavaType.INTEGER, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setInt");
        }
    }

    @Override
    public final void setLong(int n, long x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setLong", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.BIGINT, x, JavaType.LONG, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setLong");
        }
    }

    @Override
    public final void setLong(int n, long x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setLong", new Object[] {n, x, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.BIGINT, x, JavaType.LONG, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setLong");
        }
    }

    @Override
    public final void setNull(int index, int jdbcType) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setNull", new Object[] {index, jdbcType});
        checkClosed();
        setObject(setterGetParam(index), null, JavaType.OBJECT, JDBCType.of(jdbcType), null, null, false, index, null);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setNull");
        }
    }

    final void setObjectNoType(int index, Object obj, boolean forceEncrypt) throws SQLServerException {
        // Default to the JDBC type of the parameter, determined by a previous setter call or through registerOutParam.
        // This avoids repreparing unnecessarily for null values.
        Parameter param = setterGetParam(index);
        JDBCType targetJDBCType = param.getJdbcType();
        String tvpName = null;

        if (null == obj) {
            // If the JDBC type of the parameter is UNKNOWN (i.e. this is the first time the parameter is being set),
            // then use a JDBC type the converts to most server types with a null value.
            if (JDBCType.UNKNOWN == targetJDBCType)
                targetJDBCType = JDBCType.CHAR;

            setObject(param, null, JavaType.OBJECT, targetJDBCType, null, null, forceEncrypt, index, null);
        } else {
            JavaType javaType = JavaType.of(obj);
            if (JavaType.TVP == javaType) {
                // May return null if called from preparedStatement.
                tvpName = getTVPNameFromObject(index, obj);

                if ((null == tvpName) && (obj instanceof ResultSet)) {
                    throw new SQLServerException(SQLServerException.getErrString("R_TVPnotWorkWithSetObjectResultSet"),
                            null);
                }
            }
            targetJDBCType = javaType.getJDBCType(SSType.UNKNOWN, targetJDBCType);

            if (JDBCType.UNKNOWN == targetJDBCType && obj instanceof java.util.UUID) {
                javaType = JavaType.STRING;
                targetJDBCType = JDBCType.GUID;
            }

            setObject(param, obj, javaType, targetJDBCType, null, null, forceEncrypt, index, tvpName);
        }
    }

    @Override
    public final void setObject(int index, Object obj) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setObject", new Object[] {index, obj});
        checkClosed();
        setObjectNoType(index, obj, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setObject");
        }
    }

    @Override
    public final void setObject(int n, Object obj, int jdbcType) throws SQLServerException {
        String tvpName = null;
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setObject", new Object[] {n, obj, jdbcType});
        checkClosed();
        if (microsoft.sql.Types.STRUCTURED == jdbcType) {
            tvpName = getTVPNameFromObject(n, obj);
        }
        Integer precision = null, scale = null;
        if (microsoft.sql.Types.VECTOR == jdbcType && obj instanceof microsoft.sql.Vector) {
            microsoft.sql.Vector vector = (microsoft.sql.Vector) obj;
            precision = vector.getDimensionCount();
            scale = (int) VectorUtils.getScaleByte(vector.getVectorDimensionType());
        }
        
        if (microsoft.sql.Types.JSON == jdbcType) {
            setObjectNoType(n, obj, false);
        } else {
            setObject(setterGetParam(n), obj, JavaType.of(obj), JDBCType.of(jdbcType), scale, precision, false, n, tvpName);
        } 
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setObject");
        }
    }

    /**
     * {@inheritDoc}
     *
     * For character and binary target types (VARCHAR, CHAR, NVARCHAR, NCHAR, VARBINARY,
     * BINARY), {@code scaleOrLength} is interpreted as an advisory length hint that shapes
     * the parameter's declared type definition. It is never enforced: if the actual value is
     * longer than {@code scaleOrLength}, the driver widens the declared length to the actual
     * value length instead of failing or truncating. Passing a zero or negative value disables
     * the application-provided hint entirely, and the driver falls back to its default parameter
     * sizing. This keeps the historical behavior of
     * {@code setObject}, where {@code scaleOrLength} was ignored for string and binary types
     * per the JDBC 4.3 specification, while allowing applications that supply an accurate
     * hint to get a narrower parameter declaration and better plan reuse.
     *
     * Widening changes the parameter's type definition, so it may cause the statement to be
     * re-prepared. Supply a hint large enough for the largest expected value to avoid this.
     *
     * If {@link #defineParameterType(int, int, int)} has been called for the same
     * parameter, its {@code maxLength} takes precedence over {@code scaleOrLength} and,
     * unlike this hint, is enforced as a hard maximum.
     */
    @Override
    public final void setObject(int parameterIndex, Object x, int targetSqlType,
            int scaleOrLength) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setObject",
                    new Object[] {parameterIndex, x, targetSqlType, scaleOrLength});
        checkClosed();

        // scaleOrLength - for java.sql.Types.DECIMAL, java.sql.Types.NUMERIC or temporal types,
        // this is the number of digits after the decimal point. For Java Object types
        // InputStream and Reader, this is the length of the data in the stream or reader.
        // For supported short character/binary SQL types, this is treated as an advisory
        // application-provided length hint. It is never enforced: if the actual value exceeds
        // scaleOrLength, the declared parameter length is widened to the actual value length
        // so that nothing is truncated and execution does not fail.
        // Precedence: defineParameterType() hint (if present) takes priority over this value.

        Integer precision = null;
        if (microsoft.sql.Types.VECTOR == targetSqlType && x instanceof microsoft.sql.Vector) {
            precision = ((microsoft.sql.Vector) x).getDimensionCount();
        }

        JDBCType targetJDBCType = JDBCType.of(targetSqlType);

        setObject(setterGetParam(parameterIndex), x, JavaType.of(x), targetJDBCType,
            (java.sql.Types.NUMERIC == targetSqlType || java.sql.Types.DECIMAL == targetSqlType
                || java.sql.Types.TIMESTAMP == targetSqlType || java.sql.Types.TIME == targetSqlType
                || microsoft.sql.Types.DATETIMEOFFSET == targetSqlType || InputStream.class.isInstance(x)
                || Reader.class.isInstance(x) || microsoft.sql.Types.VECTOR == targetSqlType
                || JDBCType.CHAR == targetJDBCType || JDBCType.VARCHAR == targetJDBCType
                || JDBCType.NCHAR == targetJDBCType || JDBCType.NVARCHAR == targetJDBCType
                || JDBCType.BINARY == targetJDBCType || JDBCType.VARBINARY == targetJDBCType)
                    ? scaleOrLength
                    : null,
                precision, false, parameterIndex, null);

        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setObject");
        }
    }

    @Override
    public final void setObject(int parameterIndex, Object x, int targetSqlType, Integer precision,
            int scale) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setObject",
                    new Object[] {parameterIndex, x, targetSqlType, precision, scale});
        checkClosed();

        // scale - for java.sql.Types.DECIMAL or java.sql.Types.NUMERIC types,
        // this is the number of digits after the decimal point. For Java Object types
        // InputStream and Reader, this is the length of the data in the stream or reader.
        // For all other types, this value will be ignored.

        setObject(setterGetParam(parameterIndex), x, JavaType.of(x), JDBCType.of(targetSqlType),
                (java.sql.Types.NUMERIC == targetSqlType || java.sql.Types.DECIMAL == targetSqlType
                        || InputStream.class.isInstance(x) || Reader.class.isInstance(x)
                        || microsoft.sql.Types.VECTOR == targetSqlType) ? scale : null,
                precision, false, parameterIndex, null);

        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setObject");
        }
    }

    @Override
    public final void setObject(int parameterIndex, Object x, int targetSqlType, Integer precision, int scale,
            boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setObject",
                    new Object[] {parameterIndex, x, targetSqlType, precision, scale, forceEncrypt});
        checkClosed();

        // scale - for java.sql.Types.DECIMAL or java.sql.Types.NUMERIC types,
        // this is the number of digits after the decimal point. For Java Object types
        // InputStream and Reader, this is the length of the data in the stream or reader.
        // For all other types, this value will be ignored.

        setObject(setterGetParam(parameterIndex), x, JavaType.of(x), JDBCType.of(targetSqlType),
                (java.sql.Types.NUMERIC == targetSqlType || java.sql.Types.DECIMAL == targetSqlType
                        || InputStream.class.isInstance(x) || Reader.class.isInstance(x)
                        || microsoft.sql.Types.VECTOR == targetSqlType) ? scale : null,
                precision, forceEncrypt, parameterIndex, null);

        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setObject");
        }
    }

    final void setObject(Parameter param, Object obj, JavaType javaType, JDBCType jdbcType, Integer scale,
            Integer precision, boolean forceEncrypt, int parameterIndex, String tvpName) throws SQLServerException {
        assert JDBCType.UNKNOWN != jdbcType;

        // For non-null values, infer the object's JDBC type from its Java type
        // and check whether the object is settable via the specified JDBC type.
        if ((null != obj) || (JavaType.TVP == javaType)) {
            // Returns the static JDBC type that is assigned to this java type (the parameters has no effect)
            JDBCType objectJDBCType = javaType.getJDBCType(SSType.UNKNOWN, jdbcType);

            // Check convertability of the value to the desired JDBC type.
            if (!objectJDBCType.convertsTo(jdbcType))
                DataTypes.throwConversionError(objectJDBCType.toString(), jdbcType.toString());

            StreamSetterArgs streamSetterArgs = null;

            switch (javaType) {
                case READER:
                    streamSetterArgs = new StreamSetterArgs(StreamType.CHARACTER, DataTypes.UNKNOWN_STREAM_LENGTH);
                    break;

                case INPUTSTREAM:
                    streamSetterArgs = new StreamSetterArgs(
                            jdbcType.isTextual() ? StreamType.CHARACTER : StreamType.BINARY,
                            DataTypes.UNKNOWN_STREAM_LENGTH);
                    break;

                case SQLXML:
                    streamSetterArgs = new StreamSetterArgs(StreamType.SQLXML, DataTypes.UNKNOWN_STREAM_LENGTH);
                    break;
                default:
                    // Do nothing
                    break;
            }

            // typeInfo is set as null
            param.setValue(jdbcType, obj, javaType, streamSetterArgs, null, precision, scale, connection, forceEncrypt,
                    stmtColumnEncriptionSetting, parameterIndex, userSQL, tvpName, isDirectSqlExecution);
        }

        // For null values, use the specified JDBC type directly, with the exception
        // of unsupported JDBC types, which are mapped to BINARY so that they are minimally supported.
        else {
            assert JavaType.OBJECT == javaType;

            if (jdbcType.isUnsupported())
                jdbcType = JDBCType.BINARY;

            // typeInfo is set as null
            param.setValue(jdbcType, null, JavaType.OBJECT, null, null, precision, scale, connection, false,
                    stmtColumnEncriptionSetting, parameterIndex, userSQL, tvpName, isDirectSqlExecution);
        }
    }

    @Override
    public final void setObject(int index, Object obj, SQLType jdbcType) throws SQLServerException {
        setObject(index, obj, jdbcType.getVendorTypeNumber());
    }

    @Override
    public final void setObject(int parameterIndex, Object x, SQLType targetSqlType,
            int scaleOrLength) throws SQLServerException {
        setObject(parameterIndex, x, targetSqlType.getVendorTypeNumber(), scaleOrLength);
    }

    @Override
    public final void setObject(int parameterIndex, Object x, SQLType targetSqlType, Integer precision,
            Integer scale) throws SQLServerException {
        setObject(parameterIndex, x, targetSqlType.getVendorTypeNumber(), precision, scale);
    }

    @Override
    public final void setObject(int parameterIndex, Object x, SQLType targetSqlType, Integer precision, Integer scale,
            boolean forceEncrypt) throws SQLServerException {
        setObject(parameterIndex, x, targetSqlType.getVendorTypeNumber(), precision, scale, forceEncrypt);
    }

    @Override
    public final void setShort(int index, short x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setShort", new Object[] {index, x});
        checkClosed();
        setValue(index, JDBCType.SMALLINT, x, JavaType.SHORT, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setShort");
        }
    }

    @Override
    public final void setShort(int index, short x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setShort", new Object[] {index, x, forceEncrypt});
        checkClosed();
        setValue(index, JDBCType.SMALLINT, x, JavaType.SHORT, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setShort");
        }
    }

    @Override
    public final void setString(int index, String str) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setString", new Object[] {index, str});
        checkClosed();
        setValue(index, JDBCType.VARCHAR, str, JavaType.STRING, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setString");
        }
    }

    @Override
    public final void setString(int index, String str, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setString", new Object[] {index, str, forceEncrypt});
        checkClosed();
        setValue(index, JDBCType.VARCHAR, str, JavaType.STRING, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setString");
        }
    }

    @Override
    public final void setNString(int parameterIndex, String value) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setNString", new Object[] {parameterIndex, value});
        checkClosed();
        setValue(parameterIndex, JDBCType.NVARCHAR, value, JavaType.STRING, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setNString");
        }
    }

    @Override
    public final void setNString(int parameterIndex, String value, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setNString",
                    new Object[] {parameterIndex, value, forceEncrypt});
        checkClosed();
        setValue(parameterIndex, JDBCType.NVARCHAR, value, JavaType.STRING, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setNString");
        }
    }

    @Override
    public final void setTime(int n, java.sql.Time x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setTime", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.TIME, x, JavaType.TIME, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setTime");
        }
    }

    @Override
    public final void setTime(int n, java.sql.Time x, int scale) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setTime", new Object[] {n, x, scale});
        checkClosed();
        setValue(n, JDBCType.TIME, x, JavaType.TIME, null, scale, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setTime");
        }
    }

    @Override
    public final void setTime(int n, java.sql.Time x, int scale, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setTime", new Object[] {n, x, scale, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.TIME, x, JavaType.TIME, null, scale, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setTime");
        }
    }

    @Override
    public final void setTimestamp(int n, java.sql.Timestamp x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setTimestamp", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.TIMESTAMP, x, JavaType.TIMESTAMP, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setTimestamp");
        }
    }

    @Override
    public final void setTimestamp(int n, java.sql.Timestamp x, int scale) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setTimestamp", new Object[] {n, x, scale});
        checkClosed();
        setValue(n, JDBCType.TIMESTAMP, x, JavaType.TIMESTAMP, null, scale, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setTimestamp");
        }
    }

    @Override
    public final void setTimestamp(int n, java.sql.Timestamp x, int scale,
            boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setTimestamp", new Object[] {n, x, scale, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.TIMESTAMP, x, JavaType.TIMESTAMP, null, scale, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setTimestamp");
        }
    }

    @Override
    public final void setDateTimeOffset(int n, microsoft.sql.DateTimeOffset x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setDateTimeOffset", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.DATETIMEOFFSET, x, JavaType.DATETIMEOFFSET, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setDateTimeOffset");
        }
    }

    @Override
    public final void setDateTimeOffset(int n, microsoft.sql.DateTimeOffset x, int scale) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setDateTimeOffset", new Object[] {n, x, scale});
        checkClosed();
        setValue(n, JDBCType.DATETIMEOFFSET, x, JavaType.DATETIMEOFFSET, null, scale, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setDateTimeOffset");
        }
    }

    @Override
    public final void setDateTimeOffset(int n, microsoft.sql.DateTimeOffset x, int scale,
            boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setDateTimeOffset",
                    new Object[] {n, x, scale, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.DATETIMEOFFSET, x, JavaType.DATETIMEOFFSET, null, scale, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setDateTimeOffset");
        }
    }

    @Override
    public final void setDate(int n, java.sql.Date x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setDate", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.DATE, x, JavaType.DATE, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setDate");
        }
    }

    @Override
    public final void setDateTime(int n, java.sql.Timestamp x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setDateTime", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.DATETIME, x, JavaType.TIMESTAMP, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setDateTime");
        }
    }

    @Override
    public final void setDateTime(int n, java.sql.Timestamp x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setDateTime", new Object[] {n, x, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.DATETIME, x, JavaType.TIMESTAMP, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setDateTime");
        }
    }

    @Override
    public final void setSmallDateTime(int n, java.sql.Timestamp x) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setSmallDateTime", new Object[] {n, x});
        checkClosed();
        setValue(n, JDBCType.SMALLDATETIME, x, JavaType.TIMESTAMP, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setSmallDateTime");
        }
    }

    @Override
    public final void setSmallDateTime(int n, java.sql.Timestamp x, boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setSmallDateTime", new Object[] {n, x, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.SMALLDATETIME, x, JavaType.TIMESTAMP, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setSmallDateTime");
        }
    }

    @Override
    public final void setStructured(int n, String tvpName, SQLServerDataTable tvpDataTable) throws SQLServerException {
        tvpName = getTVPNameIfNull(n, tvpName);
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setStructured", new Object[] {n, tvpName, tvpDataTable});
        checkClosed();
        setValue(n, JDBCType.TVP, tvpDataTable, JavaType.TVP, tvpName);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setStructured");
        }
    }

    @Override
    public final void setStructured(int n, String tvpName, ResultSet tvpResultSet) throws SQLServerException {
        tvpName = getTVPNameIfNull(n, tvpName);
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setStructured", new Object[] {n, tvpName, tvpResultSet});
        checkClosed();
        setValue(n, JDBCType.TVP, tvpResultSet, JavaType.TVP, tvpName);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setStructured");
        }
    }

    @Override
    public final void setStructured(int n, String tvpName,
            ISQLServerDataRecord tvpBulkRecord) throws SQLServerException {
        tvpName = getTVPNameIfNull(n, tvpName);
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setStructured", new Object[] {n, tvpName, tvpBulkRecord});
        checkClosed();
        setValue(n, JDBCType.TVP, tvpBulkRecord, JavaType.TVP, tvpName);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setStructured");
        }
    }

    String getTVPNameFromObject(int n, Object obj) throws SQLServerException {
        String tvpName = null;
        if (obj instanceof SQLServerDataTable) {
            tvpName = ((SQLServerDataTable) obj).getTvpName();
        }
        // Get TVP name from SQLServerParameterMetaData if it is still null.
        return getTVPNameIfNull(n, tvpName);
    }

    String getTVPNameIfNull(int n, String tvpName) throws SQLServerException {
        if (((null == tvpName) || (0 == tvpName.length())) &&
        // Check if the CallableStatement/PreparedStatement is a stored procedure call
                (null != this.procedureName)) {
            SQLServerParameterMetaData pmd = (SQLServerParameterMetaData) this.getParameterMetaData();
            pmd.isTVP = true;

            if (!pmd.procedureIsFound) {
                MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_StoredProcedureNotFound"));
                Object[] msgArgs = {this.procedureName};
                SQLServerException.makeFromDriverError(connection, pmd, form.format(msgArgs), null, false);
            }

            try {
                String tvpNameWithoutSchema = pmd.getParameterTypeName(n);
                String tvpSchema = pmd.getTVPSchemaFromStoredProcedure(n);

                if (null != tvpSchema) {
                    tvpName = "[" + tvpSchema + "].[" + tvpNameWithoutSchema + "]";
                } else {
                    tvpName = tvpNameWithoutSchema;
                }
            } catch (SQLException e) {
                throw new SQLServerException(SQLServerException.getErrString("R_metaDataErrorForParameter"), null, 0,
                        e);
            }
        }

        return tvpName;
    }

    /**
     * @deprecated
     */
    @Deprecated
    @Override
    public final void setUnicodeStream(int n, java.io.InputStream x, int length) throws SQLException {
        SQLServerException.throwNotSupportedException(connection, this);
    }

    @Override
    public final void addBatch() throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "addBatch");
        }
        checkClosed();

        // Create the list of batch parameter values first time through
        if (batchParamValues == null)
            batchParamValues = new ArrayList<>();

        final int numParams = inOutParam.length;
        Parameter[] paramValues = new Parameter[numParams];
        for (int i = 0; i < numParams; i++)
            paramValues[i] = inOutParam[i].cloneForBatch();
        batchParamValues.add(paramValues);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "addBatch");
        }
    }

    @Override
    public final void clearBatch() throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "clearBatch");
        }
        checkClosed();
        batchParamValues = null;
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "clearBatch");
        }
    }

    @Override
    public int[] executeBatch() throws SQLServerException, BatchUpdateException, SQLTimeoutException {
        executeMethod = EXECUTE_BATCH;
        telemetryBatchApi = "execute_batch";
        try (PerformanceLog.Scope invocation = PerformanceLog.createStatementInvocationScope(this, userSQL)) {
            try {
                if (batchParamValues != null && !batchParamValues.isEmpty()) {
                    PerformanceLog.createStatementAttemptScope(this, userSQL);
                }
                return executeBatchInternal();
            } catch (SQLException e) {
                PerformanceLog.completeStatementAttempt(this, e);
                invocation.setException(e);
                throw e;
            } finally {
                PerformanceLog.completeStatementAttempt(this, null);
            }
        } finally {
            telemetryBatchApi = null;
        }
    }

    private int[] executeBatchInternal() throws SQLServerException, BatchUpdateException, SQLTimeoutException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), EXECUTE_BATCH_STRING);
        }
        if (loggerExternal.isLoggable(Level.FINER) && Util.isActivityTraceOn()) {
            loggerExternal.finer(toString() + ACTIVITY_ID + ActivityCorrelator.getCurrent().toString());
        }
        checkClosed();
        connection.unprepareUnreferencedPreparedStatementHandles(false);
        discardLastExecutionResults();

        try {
            int[] updateCounts;

            localUserSQL = userSQL;

            try {
                if (this.useBulkCopyForBatchInsert && !bulkCopyHasUnsupportedTrailingSQL && isInsert(localUserSQL)) {
                    if (null == batchParamValues) {
                        updateCounts = new int[0];
                        if (loggerExternal.isLoggable(Level.FINER)) {
                            loggerExternal.exiting(getClassNameLogging(), EXECUTE_BATCH_STRING, updateCounts);
                        }
                        return updateCounts;
                    }

                    // From the JDBC spec, section 9.1.4 - Making Batch Updates:
                    // The CallableStatement.executeBatch method (inherited from PreparedStatement) will
                    // throw a BatchUpdateException if the stored procedure returns anything other than an
                    // update count or takes OUT or INOUT parameters.
                    //
                    // Non-update count results (e.g. ResultSets) are treated as individual batch errors
                    // when they are encountered in the response.
                    //
                    // OUT and INOUT parameter checking is done here, before executing the batch. If any
                    // OUT or INOUT are present, the entire batch fails.
                    for (Parameter[] paramValues : batchParamValues) {
                        for (Parameter paramValue : paramValues) {
                            if (paramValue.isOutput()) {
                                throw new BatchUpdateException(
                                        SQLServerException.getErrString("R_outParamsNotPermittedinBatch"), null, 0,
                                        null);
                            }
                        }
                    }

                    if (null == bcOperationTableName) {
                        bcOperationTableName = parseUserSQLForTableNameDW(false, false, false, false);
                    }

                    if (null == bcOperationColumnList) {
                        bcOperationColumnList = parseUserSQLForColumnListDW();
                    }

                    if (null == bcOperationValueList) {
                        bcOperationValueList = parseUserSQLForValueListDW(false);

                        // Only meaningful right after the statement has been parsed. On subsequent calls the
                        // parse results are served from the cache above and localUserSQL still holds the full,
                        // unconsumed statement, which would incorrectly look like trailing content.
                        checkAdditionalQuery();
                    }

                    try (SQLServerStatement stmt = (SQLServerStatement) connection.createStatement(
                            ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY, connection.getHoldability(),
                            stmtColumnEncriptionSetting);
                            SQLServerResultSet rs = stmt
                                    .executeQueryInternal("sp_executesql N'SET FMTONLY ON SELECT * FROM "
                                            + Util.escapeSingleQuotes(
                                                    Util.escapeMultiPartIdentifier(bcOperationTableName))
                                            + " '")) {
                        Map<Integer, Integer> columnMappings = null;
                        if (null != bcOperationColumnList && !bcOperationColumnList.isEmpty()) {
                            if (bcOperationColumnList.size() != bcOperationValueList.size()) {

                                MessageFormat form = new MessageFormat(
                                        SQLServerException.getErrString("R_colNotMatchTable"));
                                Object[] msgArgs = {bcOperationColumnList.size(), bcOperationValueList.size()};
                                throw new IllegalArgumentException(form.format(msgArgs));
                            }
                            columnMappings = new HashMap<>(bcOperationColumnList.size());
                        } else {
                            if (rs.getColumnCount() != bcOperationValueList.size()) {
                                MessageFormat form = new MessageFormat(
                                        SQLServerException.getErrString("R_colNotMatchTable"));
                                Object[] msgArgs = {rs.getColumnCount(), bcOperationValueList.size()};
                                throw new IllegalArgumentException(form.format(msgArgs));
                            }
                        }

                        SQLServerBulkBatchInsertRecord batchRecord = new SQLServerBulkBatchInsertRecord(
                                batchParamValues, bcOperationColumnList, bcOperationValueList, null, isDBColationCaseSensitive());

                        for (int i = 1; i <= rs.getColumnCount(); i++) {
                            Column c = rs.getColumn(i);
                            CryptoMetadata cryptoMetadata = c.getCryptoMetadata();
                            int jdbctype;
                            TypeInfo ti = c.getTypeInfo();
                            if (ti.getUpdatability() == 0) { // Skip read only columns
                                continue;
                            }
                            checkValidColumns(ti);
                            if (null != cryptoMetadata) {
                                jdbctype = cryptoMetadata.getBaseTypeInfo().getSSType().getJDBCType().getIntValue();
                            } else {
                                jdbctype = ti.getSSType().getJDBCType().getIntValue();
                            }
                            if (null != bcOperationColumnList && !bcOperationColumnList.isEmpty()) {
                                // connection contains database name
                                boolean isCaseSensitive = isDBColationCaseSensitive();
                                int columnIndex = -1;
                                if (isCaseSensitive) {
                                    columnIndex = bcOperationColumnList.indexOf(c.getColumnName());
                                } else {
                                    // find index ignore case
                                    for (int opi = 0; opi < bcOperationColumnList.size(); opi++) {
                                        String opCol = bcOperationColumnList.get(opi);
                                        if (opCol != null && opCol.equalsIgnoreCase(c.getColumnName())) {
                                            columnIndex = opi;
                                            break;
                                        }
                                    }
                                }

                                if (columnIndex > -1) {
                                    columnMappings.put(columnIndex + 1, i);
                                    batchRecord.addColumnMetadata(columnIndex + 1, c.getColumnName(), jdbctype,
                                            ti.getPrecision(), ti.getScale());
                                }
                            } else {
                                batchRecord.addColumnMetadata(i, c.getColumnName(), jdbctype, ti.getPrecision(),
                                        ti.getScale());
                            }
                        }

                        if (null == bcOperation) {
                            bcOperation = new SQLServerBulkCopy(connection);
                            SQLServerBulkCopyOptions option = new SQLServerBulkCopyOptions(connection);
                            option.setBulkCopyTimeout(queryTimeout);
                            bcOperation.setBulkCopyOptions(option);
                            bcOperation.setDestinationTableName(bcOperationTableName);
                            if (columnMappings != null) {
                                for (Entry<Integer, Integer> pair : columnMappings.entrySet()) {
                                    bcOperation.addColumnMapping(pair.getKey(), pair.getValue());
                                }
                            }
                            bcOperation.setStmtColumnEncriptionSetting(this.getStmtColumnEncriptionSetting());
                            bcOperation.setDestinationTableMetadata(rs);
                        }

                        writeBatchWithBulkCopy(batchRecord);

                        updateCounts = new int[batchParamValues.size()];
                        for (int i = 0; i < batchParamValues.size(); ++i) {
                            updateCounts[i] = 1;
                        }

                        if (loggerExternal.isLoggable(Level.FINER)) {
                            loggerExternal.exiting(getClassNameLogging(), EXECUTE_BATCH_STRING, updateCounts);
                        }
                        return updateCounts;
                    }
                }
            } catch (SQLException e) {
                // throw a BatchUpdateException with the given error message, and return null for the updateCounts.
                StatementPerformanceState.recordBatchExceptionSource(this, e);
                throw new BatchUpdateException(e.getMessage(), null, 0, null);
            } catch (IllegalArgumentException e) {
                // If we fail with IllegalArgumentException, fall back to the original batch insert logic.
                if (getStatementLogger().isLoggable(java.util.logging.Level.FINE)) {
                    getStatementLogger().fine("Parsing user's Batch Insert SQL Query failed: " + e.getMessage());
                    getStatementLogger().fine("Falling back to the original implementation for Batch Insert.");
                }
            }

            if (null == batchParamValues)
                updateCounts = new int[0];
            else {
                // From the JDBC spec, section 9.1.4 - Making Batch Updates:
                // The CallableStatement.executeBatch method (inherited from PreparedStatement) will
                // throw a BatchUpdateException if the stored procedure returns anything other than an
                // update count or takes OUT or INOUT parameters.
                //
                // Non-update count results (e.g. ResultSets) are treated as individual batch errors
                // when they are encountered in the response.
                //
                // OUT and INOUT parameter checking is done here, before executing the batch. If any
                // OUT or INOUT are present, the entire batch fails.
                for (Parameter[] paramValues : batchParamValues) {
                    for (Parameter paramValue : paramValues) {
                        if (paramValue.isOutput()) {
                            throw new BatchUpdateException(
                                    SQLServerException.getErrString("R_outParamsNotPermittedinBatch"), null, 0, null);
                        }
                    }
                }

                PrepStmtBatchExecCmd batchCommand = new PrepStmtBatchExecCmd(this);

                executeStatement(batchCommand);

                updateCounts = new int[batchCommand.updateCounts.length];
                for (int i = 0; i < batchCommand.updateCounts.length; ++i)
                    updateCounts[i] = (int) batchCommand.updateCounts[i];

                // Transform the SQLException into a BatchUpdateException with the update counts.
                if (null != batchCommand.batchException) {
                    StatementPerformanceState.recordBatchExceptionSource(this, batchCommand.batchException);
                    throw new BatchUpdateException(batchCommand.batchException.getMessage(),
                            batchCommand.batchException.getSQLState(), batchCommand.batchException.getErrorCode(),
                            updateCounts);

                }
            }

            if (loggerExternal.isLoggable(Level.FINER)) {
                loggerExternal.exiting(getClassNameLogging(), EXECUTE_BATCH_STRING, updateCounts);
            }
            return updateCounts;
        } finally {
            batchParamValues = null;
        }
    }

    @Override
    public long[] executeLargeBatch() throws SQLServerException, BatchUpdateException, SQLTimeoutException {
        executeMethod = EXECUTE_BATCH;
        telemetryBatchApi = "execute_large_batch";
        try (PerformanceLog.Scope invocation = PerformanceLog.createStatementInvocationScope(this, userSQL)) {
            try {
                if (batchParamValues != null && !batchParamValues.isEmpty()) {
                    PerformanceLog.createStatementAttemptScope(this, userSQL);
                }
                return executeLargeBatchInternal();
            } catch (SQLException e) {
                PerformanceLog.completeStatementAttempt(this, e);
                invocation.setException(e);
                throw e;
            } finally {
                PerformanceLog.completeStatementAttempt(this, null);
            }
        } finally {
            telemetryBatchApi = null;
        }
    }

    private long[] executeLargeBatchInternal() throws SQLServerException, BatchUpdateException, SQLTimeoutException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "executeLargeBatch");
        }
        if (loggerExternal.isLoggable(Level.FINER) && Util.isActivityTraceOn()) {
            loggerExternal.finer(toString() + ACTIVITY_ID + ActivityCorrelator.getCurrent().toString());
        }
        checkClosed();
        connection.unprepareUnreferencedPreparedStatementHandles(false);
        discardLastExecutionResults();

        try {
            long[] updateCounts;

            localUserSQL = userSQL;

            try {
                if (this.useBulkCopyForBatchInsert && !bulkCopyHasUnsupportedTrailingSQL && isInsert(localUserSQL)) {
                    if (null == batchParamValues) {
                        updateCounts = new long[0];
                        if (loggerExternal.isLoggable(Level.FINER)) {
                            loggerExternal.exiting(getClassNameLogging(), "executeLargeBatch", updateCounts);
                        }
                        return updateCounts;
                    }

                    // From the JDBC spec, section 9.1.4 - Making Batch Updates:
                    // The CallableStatement.executeBatch method (inherited from PreparedStatement) will
                    // throw a BatchUpdateException if the stored procedure returns anything other than an
                    // update count or takes OUT or INOUT parameters.
                    //
                    // Non-update count results (e.g. ResultSets) are treated as individual batch errors
                    // when they are encountered in the response.
                    //
                    // OUT and INOUT parameter checking is done here, before executing the batch. If any
                    // OUT or INOUT are present, the entire batch fails.
                    for (Parameter[] paramValues : batchParamValues) {
                        for (Parameter paramValue : paramValues) {
                            if (paramValue.isOutput()) {
                                throw new BatchUpdateException(
                                        SQLServerException.getErrString("R_outParamsNotPermittedinBatch"), null, 0,
                                        null);
                            }
                        }
                    }

                    if (null == bcOperationTableName) {
                        bcOperationTableName = parseUserSQLForTableNameDW(false, false, false, false);
                    }

                    if (null == bcOperationColumnList) {
                        bcOperationColumnList = parseUserSQLForColumnListDW();
                    }

                    if (null == bcOperationValueList) {
                        bcOperationValueList = parseUserSQLForValueListDW(false);

                        // Only meaningful right after the statement has been parsed. On subsequent calls the
                        // parse results are served from the cache above and localUserSQL still holds the full,
                        // unconsumed statement, which would incorrectly look like trailing content.
                        checkAdditionalQuery();
                    }

                    try (SQLServerStatement stmt = (SQLServerStatement) connection.createStatement(
                            ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY, connection.getHoldability(),
                            stmtColumnEncriptionSetting);
                            SQLServerResultSet rs = stmt
                                    .executeQueryInternal("sp_executesql N'SET FMTONLY ON SELECT * FROM "
                                            + Util.escapeSingleQuotes(
                                                    Util.escapeMultiPartIdentifier(bcOperationTableName))
                                            + " '")) {
                        if (null != bcOperationColumnList && !bcOperationColumnList.isEmpty()) {
                            if (bcOperationColumnList.size() != bcOperationValueList.size()) {
                                MessageFormat form = new MessageFormat(
                                        SQLServerException.getErrString("R_colNotMatchTable"));
                                Object[] msgArgs = {bcOperationColumnList.size(), bcOperationValueList.size()};
                                throw new IllegalArgumentException(form.format(msgArgs));
                            }
                        } else {
                            if (rs.getColumnCount() != bcOperationValueList.size()) {
                                MessageFormat form = new MessageFormat(
                                        SQLServerException.getErrString("R_colNotMatchTable"));
                                Object[] msgArgs = {bcOperationColumnList != null ? bcOperationColumnList.size() : 0,
                                        bcOperationValueList.size()};
                                throw new IllegalArgumentException(form.format(msgArgs));
                            }
                        }

                        SQLServerBulkBatchInsertRecord batchRecord = new SQLServerBulkBatchInsertRecord(
                                batchParamValues, bcOperationColumnList, bcOperationValueList, null, isDBColationCaseSensitive());

                        for (int i = 1; i <= rs.getColumnCount(); i++) {
                            Column c = rs.getColumn(i);
                            CryptoMetadata cryptoMetadata = c.getCryptoMetadata();
                            int jdbctype;
                            TypeInfo ti = c.getTypeInfo();
                            checkValidColumns(ti);
                            if (null != cryptoMetadata) {
                                jdbctype = cryptoMetadata.getBaseTypeInfo().getSSType().getJDBCType().getIntValue();
                            } else {
                                jdbctype = ti.getSSType().getJDBCType().getIntValue();
                            }
                            batchRecord.addColumnMetadata(i, c.getColumnName(), jdbctype, ti.getPrecision(),
                                    ti.getScale());
                        }

                        if (null == bcOperation) {
                            bcOperation = new SQLServerBulkCopy(connection);
                            SQLServerBulkCopyOptions option = new SQLServerBulkCopyOptions(connection);
                            option.setBulkCopyTimeout(queryTimeout);
                            bcOperation.setBulkCopyOptions(option);
                            bcOperation.setDestinationTableName(bcOperationTableName);
                            bcOperation.setStmtColumnEncriptionSetting(this.getStmtColumnEncriptionSetting());
                            bcOperation.setDestinationTableMetadata(rs);
                        }

                        writeBatchWithBulkCopy(batchRecord);

                        updateCounts = new long[batchParamValues.size()];
                        for (int i = 0; i < batchParamValues.size(); ++i) {
                            updateCounts[i] = 1;
                        }

                        if (loggerExternal.isLoggable(Level.FINER)) {
                            loggerExternal.exiting(getClassNameLogging(), "executeLargeBatch", updateCounts);
                        }
                        return updateCounts;
                    }
                }
            } catch (SQLException e) {
                // throw a BatchUpdateException with the given error message, and return null for the updateCounts.
                StatementPerformanceState.recordBatchExceptionSource(this, e);
                throw new BatchUpdateException(e.getMessage(), null, 0, null);
            } catch (IllegalArgumentException e) {
                // If we fail with IllegalArgumentException, fall back to the original batch insert logic.
                if (getStatementLogger().isLoggable(java.util.logging.Level.FINE)) {
                    getStatementLogger().fine("Parsing user's Batch Insert SQL Query failed: " + e.getMessage());
                    getStatementLogger().fine("Falling back to the original implementation for Batch Insert.");
                }
            }

            if (null == batchParamValues)
                updateCounts = new long[0];
            else {
                // From the JDBC spec, section 9.1.4 - Making Batch Updates:
                // The CallableStatement.executeBatch method (inherited from PreparedStatement) will
                // throw a BatchUpdateException if the stored procedure returns anything other than an
                // update count or takes OUT or INOUT parameters.
                //
                // Non-update count results (e.g. ResultSets) are treated as individual batch errors
                // when they are encountered in the response.
                //
                // OUT and INOUT parameter checking is done here, before executing the batch. If any
                // OUT or INOUT are present, the entire batch fails.
                for (Parameter[] paramValues : batchParamValues) {
                    for (Parameter paramValue : paramValues) {
                        if (paramValue.isOutput()) {
                            throw new BatchUpdateException(
                                    SQLServerException.getErrString("R_outParamsNotPermittedinBatch"), null, 0, null);
                        }
                    }
                }

                PrepStmtBatchExecCmd batchCommand = new PrepStmtBatchExecCmd(this);

                executeStatement(batchCommand);

                updateCounts = new long[batchCommand.updateCounts.length];

                System.arraycopy(batchCommand.updateCounts, 0, updateCounts, 0, batchCommand.updateCounts.length);

                // Transform the SQLException into a BatchUpdateException with the update counts.
                if (null != batchCommand.batchException) {
                    StatementPerformanceState.recordBatchExceptionSource(this, batchCommand.batchException);
                    DriverJDBCVersion.throwBatchUpdateException(batchCommand.batchException, updateCounts);
                }
            }

            if (loggerExternal.isLoggable(Level.FINER)) {
                loggerExternal.exiting(getClassNameLogging(), "executeLargeBatch", updateCounts);
            }
            return updateCounts;
        } finally {
            batchParamValues = null;
        }
    }

    private boolean isDBColationCaseSensitive() throws SQLServerException {
        if (null == connection.getDatabaseCollation())
            return false;
        return connection.getDatabaseCollation().getIsCaseSensitive();
    }

    private void checkValidColumns(TypeInfo ti) throws SQLServerException {
        int jdbctype = ti.getSSType().getJDBCType().getIntValue();
        String typeName;
        MessageFormat form;
        switch (jdbctype) {
            case microsoft.sql.Types.DATETIME:
            case microsoft.sql.Types.SMALLDATETIME:
            case microsoft.sql.Types.MONEY:
            case microsoft.sql.Types.SMALLMONEY:
            case java.sql.Types.DATE:
            case java.sql.Types.TIME:
            case microsoft.sql.Types.DATETIMEOFFSET:
                typeName = ti.getSSTypeName();
                if (connection.isAzureDW()) {
                    // Azure DW does not support these data types.
                    form = new MessageFormat(SQLServerException.getErrString("R_BulkTypeNotSupportedDW"));
                    throw new IllegalArgumentException(form.format(new Object[] { typeName }));
                }
            case java.sql.Types.INTEGER:
            case java.sql.Types.SMALLINT:
            case java.sql.Types.BIGINT:
            case java.sql.Types.BIT:
            case java.sql.Types.TINYINT:
            case java.sql.Types.DOUBLE:
            case java.sql.Types.REAL:
            case java.sql.Types.DECIMAL:
            case java.sql.Types.NUMERIC:
            case microsoft.sql.Types.GUID:
            case java.sql.Types.CHAR:
            case java.sql.Types.NCHAR:
            case java.sql.Types.LONGVARCHAR:
            case java.sql.Types.VARCHAR:
            case java.sql.Types.LONGNVARCHAR:
            case java.sql.Types.NVARCHAR:
            case java.sql.Types.BINARY:
            case java.sql.Types.LONGVARBINARY:
            case java.sql.Types.VARBINARY:
            case microsoft.sql.Types.VECTOR:
            case microsoft.sql.Types.JSON:
                // Spatial datatypes fall under Varbinary, check if the UDT is geometry/geography.
                typeName = ti.getSSTypeName();
                if ("geometry".equalsIgnoreCase(typeName) || "geography".equalsIgnoreCase(typeName)) {
                    form = new MessageFormat(SQLServerException.getErrString("R_BulkTypeNotSupported"));
                    throw new IllegalArgumentException(form.format(new Object[] {typeName}));
                }
            case java.sql.Types.TIMESTAMP:
            case 2013: // java.sql.Types.TIME_WITH_TIMEZONE
            case 2014: // java.sql.Types.TIMESTAMP_WITH_TIMEZONE
            case microsoft.sql.Types.SQL_VARIANT:
                return;
            default: {
                form = new MessageFormat(SQLServerException.getErrString("R_BulkTypeNotSupported"));
                String unsupportedDataType = JDBCType.of(jdbctype).toString();
                throw new IllegalArgumentException(form.format(new Object[] {unsupportedDataType}));
            }
        }
    }

    private void checkAdditionalQuery() {
        while (checkAndRemoveCommentsAndSpace(true)) {}

        // Once the VALUES list has been consumed, only comments, whitespace or semicolons may remain.
        // Any other trailing content (for example an OPTION (...) query hint) cannot be honored by the
        // Bulk Copy API. Throw so the caller falls back to the regular batch execution path, which sends
        // the full statement - including the trailing clause - to the server.
        if (null != localUserSQL && !localUserSQL.trim().isEmpty()) {
            // Parsed values are already cached. Remember rejection before throwing so later batches cannot
            // skip this check and use the cached values to execute only the supported prefix of the SQL.
            bulkCopyHasUnsupportedTrailingSQL = true;
            MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_invalidSQL"));
            Object[] msgArgs = {localUserSQL};
            throw new IllegalArgumentException(form.format(msgArgs));
        }
    }

    private String parseUserSQLForTableNameDW(boolean hasInsertBeenFound, boolean hasIntoBeenFound,
            boolean hasTableBeenFound, boolean isExpectingTableName) throws SQLServerException {
        // As far as finding the table name goes, There are two cases:
        // Insert into <tableName> and Insert <tableName>
        // And there could be in-line comments (with /* and */) in between.
        // This method assumes the localUserSQL string starts with "insert".
        while (checkAndRemoveCommentsAndSpace(false)) {}

        StringBuilder sb = new StringBuilder();

        // If table has been found and the next character is not a . at this point, we've finished parsing the table
        // name.
        // This if statement is needed to handle the case where the user has something like:
        // [dbo] . /* random comment */ [tableName]
        if (hasTableBeenFound && !isExpectingTableName) {
            if (checkSQLLength(1) && ".".equalsIgnoreCase(localUserSQL.substring(0, 1))) {
                sb.append(".");
                localUserSQL = localUserSQL.substring(1);
                return sb.toString() + parseUserSQLForTableNameDW(true, true, true, true);
            } else {
                return "";
            }
        }

        if (!hasInsertBeenFound && checkSQLLength(6) && "insert".equalsIgnoreCase(localUserSQL.substring(0, 6))) {
            localUserSQL = localUserSQL.substring(6);
            return parseUserSQLForTableNameDW(true, hasIntoBeenFound, hasTableBeenFound, isExpectingTableName);
        }

        if (!hasIntoBeenFound && checkSQLLength(6) && "into".equalsIgnoreCase(localUserSQL.substring(0, 4))) {
            // is it really "into"?
            // if the "into" is followed by a blank space or /*, then yes.
            if (Character.isWhitespace(localUserSQL.charAt(4))
                    || (localUserSQL.charAt(4) == '/' && localUserSQL.charAt(5) == '*')) {
                localUserSQL = localUserSQL.substring(4);
                return parseUserSQLForTableNameDW(hasInsertBeenFound, true, hasTableBeenFound, isExpectingTableName);
            }

            // otherwise, we found the token that either contains the databasename.tablename or tablename.
            // Recursively handle this, but into has been found. (or rather, it's absent in the query - the "into"
            // keyword is optional)
            return parseUserSQLForTableNameDW(hasInsertBeenFound, true, hasTableBeenFound, isExpectingTableName);
        }

        // At this point, the next token has to be the table name.
        // It could be encapsulated in [], "", or have a database name preceding the table name.
        // If it's encapsulated in [] or "", we need be more careful with parsing as anything could go into []/"".
        // For ] or ", they can be escaped by ]] or "", watch out for this too.
        if (checkSQLLength(1) && "[".equalsIgnoreCase(localUserSQL.substring(0, 1))) {
            int tempint = localUserSQL.indexOf(']', 1);

            // ] has not been found, this is wrong.
            if (tempint < 0) {
                MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_invalidSQL"));
                Object[] msgArgs = {localUserSQL};
                throw new IllegalArgumentException(form.format(msgArgs));
            }

            // keep checking if it's escaped
            while (tempint >= 0 && checkSQLLength(tempint + 2) && localUserSQL.charAt(tempint + 1) == ']') {
                tempint = localUserSQL.indexOf(']', tempint + 2);
            }

            // we've found a ] that is actually trying to close the square bracket.
            // return tablename + potentially more that's part of the table name
            sb.append(localUserSQL.substring(0, tempint + 1));
            localUserSQL = localUserSQL.substring(tempint + 1);
            return sb.toString() + parseUserSQLForTableNameDW(true, true, true, false);
        }

        // do the same for ""
        if (checkSQLLength(1) && "\"".equalsIgnoreCase(localUserSQL.substring(0, 1))) {
            int tempint = localUserSQL.indexOf('"', 1);

            // \" has not been found, this is wrong.
            if (tempint < 0) {
                MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_invalidSQL"));
                Object[] msgArgs = {localUserSQL};
                throw new IllegalArgumentException(form.format(msgArgs));
            }

            // keep checking if it's escaped
            while (tempint >= 0 && checkSQLLength(tempint + 2) && localUserSQL.charAt(tempint + 1) == '\"') {
                tempint = localUserSQL.indexOf('"', tempint + 2);
            }

            // we've found a " that is actually trying to close the quote.
            // return tablename + potentially more that's part of the table name
            sb.append(localUserSQL.substring(0, tempint + 1));
            localUserSQL = localUserSQL.substring(tempint + 1);
            return sb.toString() + parseUserSQLForTableNameDW(true, true, true, false);
        }

        // At this point, the next chunk of string is the table name, without starting with [ or ".
        while (localUserSQL.length() > 0) {
            // Keep going until the end of the table name is signalled - either a ., whitespace, bracket ; or comment is
            // encountered.
            if (localUserSQL.charAt(0) == '.' || localUserSQL.charAt(0) == '('
                    || Character.isWhitespace(localUserSQL.charAt(0)) || checkAndRemoveCommentsAndSpace(false)) {
                return sb.toString() + parseUserSQLForTableNameDW(true, true, true, false);
            } else if (localUserSQL.charAt(0) == ';') {
                throw new IllegalArgumentException(SQLServerException.getErrString("R_endOfQueryDetected"));
            } else {
                sb.append(localUserSQL.charAt(0));
                localUserSQL = localUserSQL.substring(1);
            }
        }

        // It shouldn't come here. If we did, something is wrong.
        MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_invalidSQL"));
        Object[] msgArgs = {localUserSQL};
        throw new IllegalArgumentException(form.format(msgArgs));
    }

    private ArrayList<String> parseUserSQLForColumnListDW() {
        // ignore all comments
        while (checkAndRemoveCommentsAndSpace(false)) {}

        // check if optional column list was provided
        // Columns can have the form of c1, [c1] or "c1". It can escape ] or " by ]] or "".
        if (checkSQLLength(1) && "(".equalsIgnoreCase(localUserSQL.substring(0, 1))) {
            localUserSQL = localUserSQL.substring(1);
            return parseUserSQLForColumnListDWHelper(new ArrayList<String>());
        }
        return null;
    }

    private ArrayList<String> parseUserSQLForColumnListDWHelper(ArrayList<String> listOfColumns) {
        // ignore all comments
        while (checkAndRemoveCommentsAndSpace(false)) {}

        StringBuilder sb = new StringBuilder();
        while (localUserSQL.length() > 0) {
            while (checkAndRemoveCommentsAndSpace(false)) {}

            // exit condition
            if (checkSQLLength(1) && localUserSQL.charAt(0) == ')') {
                localUserSQL = localUserSQL.substring(1);
                return listOfColumns;
            }

            // ignore ,
            // we've confirmed length is more than 0.
            if (localUserSQL.charAt(0) == ',') {
                localUserSQL = localUserSQL.substring(1);
                while (checkAndRemoveCommentsAndSpace(false)) {}
            }

            // handle [] case
            if (localUserSQL.charAt(0) == '[') {
                int tempint = localUserSQL.indexOf(']', 1);

                // ] has not been found, this is wrong.
                if (tempint < 0) {
                    MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_invalidSQL"));
                    Object[] msgArgs = {localUserSQL};
                    throw new IllegalArgumentException(form.format(msgArgs));
                }

                // keep checking if it's escaped
                while (tempint >= 0 && checkSQLLength(tempint + 2) && localUserSQL.charAt(tempint + 1) == ']') {
                    localUserSQL = localUserSQL.substring(0, tempint) + localUserSQL.substring(tempint + 1);
                    tempint = localUserSQL.indexOf(']', tempint + 1);
                }

                // we've found a ] that is actually trying to close the square bracket.
                String tempstr = localUserSQL.substring(1, tempint);
                localUserSQL = localUserSQL.substring(tempint + 1);
                listOfColumns.add(tempstr);
                continue; // proceed with the rest of the string
            }

            // handle "" case
            if (localUserSQL.charAt(0) == '\"') {
                int tempint = localUserSQL.indexOf('"', 1);

                // \" has not been found, this is wrong.
                if (tempint < 0) {
                    MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_invalidSQL"));
                    Object[] msgArgs = {localUserSQL};
                    throw new IllegalArgumentException(form.format(msgArgs));
                }

                // keep checking if it's escaped
                while (tempint >= 0 && checkSQLLength(tempint + 2) && localUserSQL.charAt(tempint + 1) == '\"') {
                    localUserSQL = localUserSQL.substring(0, tempint) + localUserSQL.substring(tempint + 1);
                    tempint = localUserSQL.indexOf('"', tempint + 1);
                }

                // we've found a " that is actually trying to close the quote.
                String tempstr = localUserSQL.substring(1, tempint);
                localUserSQL = localUserSQL.substring(tempint + 1);
                listOfColumns.add(tempstr);
                continue; // proceed with the rest of the string
            }

            // At this point, the next chunk of string is the column name, without starting with [ or ".
            while (localUserSQL.length() > 0) {
                if (checkAndRemoveCommentsAndSpace(false)) {
                    continue;
                }
                if (localUserSQL.charAt(0) == ',') {
                    localUserSQL = localUserSQL.substring(1);
                    listOfColumns.add(sb.toString());
                    sb.setLength(0);
                    break; // exit this while loop, but continue parsing.
                } else if (localUserSQL.charAt(0) == ')') {
                    localUserSQL = localUserSQL.substring(1);
                    listOfColumns.add(sb.toString());
                    return listOfColumns; // reached exit condition.
                } else {
                    sb.append(localUserSQL.charAt(0));
                    localUserSQL = localUserSQL.substring(1);
                    localUserSQL = localUserSQL.trim(); // add an entry.
                }
            }
        }

        // It shouldn't come here. If we did, something is wrong.
        // most likely we couldn't hit the exit condition and just parsed until the end of the string.
        MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_invalidSQL"));
        Object[] msgArgs = {localUserSQL};
        throw new IllegalArgumentException(form.format(msgArgs));
    }

    private ArrayList<String> parseUserSQLForValueListDW(boolean hasValuesBeenFound) {
        // ignore all comments
        if (checkAndRemoveCommentsAndSpace(false)) {}

        if (!hasValuesBeenFound) {
            // look for keyword "VALUES"
            if (checkSQLLength(6) && "VALUES".equalsIgnoreCase(localUserSQL.substring(0, 6))) {
                localUserSQL = localUserSQL.substring(6);

                // ignore all comments
                while (checkAndRemoveCommentsAndSpace(false)) {}

                if (checkSQLLength(1) && "(".equalsIgnoreCase(localUserSQL.substring(0, 1))) {
                    localUserSQL = localUserSQL.substring(1);
                    return parseUserSQLForValueListDWHelper(new ArrayList<String>());
                }
            }
        } else {
            // ignore all comments
            while (checkAndRemoveCommentsAndSpace(false)) {}

            if (checkSQLLength(1) && "(".equalsIgnoreCase(localUserSQL.substring(0, 1))) {
                localUserSQL = localUserSQL.substring(1);
                return parseUserSQLForValueListDWHelper(new ArrayList<String>());
            }
        }

        // shouldn't come here, as the list of values is mandatory.
        MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_invalidSQL"));
        Object[] msgArgs = {localUserSQL};
        throw new IllegalArgumentException(form.format(msgArgs));
    }

    private ArrayList<String> parseUserSQLForValueListDWHelper(ArrayList<String> listOfValues) {
        // ignore all comments
        while (checkAndRemoveCommentsAndSpace(false)) {}

        // At this point, the next chunk of string is the value, without starting with ' (most likely a ?).
        StringBuilder sb = new StringBuilder();
        while (localUserSQL.length() > 0) {
            if (checkAndRemoveCommentsAndSpace(false)) {
                continue;
            }
            if (localUserSQL.charAt(0) == ',' || localUserSQL.charAt(0) == ')') {

                if (!"?".equals(sb.toString())) {
                    // throw IllegalArgumentException and fallback to original logic for batch insert
                    // Wildcards (?) are the only supported parameters for this functionality
                    // Does not support functions or literals (e.g. len(), 'string', 1, etc.)
                    throw new IllegalArgumentException(SQLServerException.getErrString("R_onlyFullParamAllowed"));
                }

                if (localUserSQL.charAt(0) == ',') {
                    localUserSQL = localUserSQL.substring(1);
                    listOfValues.add(sb.toString());
                    sb.setLength(0);
                } else {
                    localUserSQL = localUserSQL.substring(1);
                    listOfValues.add(sb.toString());
                    return listOfValues; // reached exit condition.
                }
                
            } else {
                sb.append(localUserSQL.charAt(0));
                localUserSQL = localUserSQL.substring(1);
                localUserSQL = localUserSQL.trim(); // add entry.
            }
        }

        // It shouldn't come here. If we did, something is wrong.
        MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_invalidSQL"));
        Object[] msgArgs = {localUserSQL};
        throw new IllegalArgumentException(form.format(msgArgs));
    }

    private boolean checkAndRemoveCommentsAndSpace(boolean checkForSemicolon) {
        localUserSQL = localUserSQL.trim();

        // Trim between semicolons as well, so whitespace separated ones such as "; ;" are fully consumed.
        while (checkForSemicolon && null != localUserSQL && localUserSQL.length() > 0
                && localUserSQL.charAt(0) == ';') {
            localUserSQL = localUserSQL.substring(1).trim();
        }

        if (null == localUserSQL || localUserSQL.length() < 2) {
            return false;
        }

        if ("/*".equalsIgnoreCase(localUserSQL.substring(0, 2))) {
            // T-SQL permits nested block comments. Stop only at the outer terminator so comment text
            // cannot be mistaken for trailing SQL and permanently disable Bulk Copy.
            int depth = 1;
            int offset = 2;
            while (offset + 1 < localUserSQL.length()) {
                char current = localUserSQL.charAt(offset);
                char next = localUserSQL.charAt(offset + 1);
                if ('/' == current && '*' == next) {
                    depth++;
                    offset += 2;
                } else if ('*' == current && '/' == next) {
                    depth--;
                    offset += 2;
                    if (0 == depth) {
                        localUserSQL = localUserSQL.substring(offset);
                        return true;
                    }
                } else {
                    offset++;
                }
            }
            // Leave an unterminated comment intact for SQL validation. In particular, trailing-SQL
            // validation must remember rejection even when the VALUES list has already been cached.
            return false;
        }

        if ("--".equalsIgnoreCase(localUserSQL.substring(0, 2))) {
            int temp = localUserSQL.indexOf('\n') + 1;
            if (temp <= 0) {
                localUserSQL = "";
                return false;
            }
            localUserSQL = localUserSQL.substring(temp);
            return true;
        }

        return false;
    }

    private boolean checkSQLLength(int length) {
        if (null == localUserSQL || localUserSQL.length() < length) {
            MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_invalidSQL"));
            Object[] msgArgs = {localUserSQL};
            throw new IllegalArgumentException(form.format(msgArgs));
        }
        return true;
    }

    /**
     * Prepare statement batch execute command
     */
    private final class PrepStmtBatchExecCmd extends TDSCommand {
        /**
         * Always update serialVersionUID when prompted.
         */
        private static final long serialVersionUID = 5225705304799552318L;

        private final SQLServerPreparedStatement stmt;
        SQLServerException batchException;
        long[] updateCounts;

        PrepStmtBatchExecCmd(SQLServerPreparedStatement stmt) {
            super(stmt.toString() + " executeBatch", queryTimeout, cancelQueryTimeoutSeconds);
            this.stmt = stmt;
            stmt.executeMethod = EXECUTE_BATCH;
        }

        final boolean doExecute() throws SQLServerException {
            stmt.doExecutePreparedStatementBatch(this);
            return true;
        }

        @Override
        final void processResponse(TDSReader tdsReader) throws SQLServerException {
            ensureExecuteResultsReader(tdsReader);
            processExecuteResults();
        }
    }

    final void doExecutePreparedStatementBatch(PrepStmtBatchExecCmd batchCommand)
            throws SQLServerException {
        executeMethod = EXECUTE_BATCH;
        batchCommand.batchException = null;
        final int numBatches = batchParamValues.size();
        batchCommand.updateCounts = new long[numBatches];
        for (int i = 0; i < numBatches; i++)
            batchCommand.updateCounts[i] = Statement.EXECUTE_FAILED; // Init to unknown status EXECUTE_FAILED

        int numBatchesPrepared = 0;
        int numBatchesExecuted = 0;
        boolean isScopeTempTablesToConnectionMethod = connection.getPrepareMethod()
                .equals(PrepareMethod.SCOPE_TEMP_TABLES_TO_CONNECTION.toString());

        if (isSelect(userSQL)) {
            SQLServerException.makeFromDriverError(connection, this,
                    SQLServerException.getErrString("R_selectNotPermittedinBatch"), null, true);
        }

        // Make sure any previous maxRows limitation on the connection is removed.
        connection.setMaxRows(0);

        // Direct SQL execution handles the batch with literal parameter substitution. This is prepareMethod=none, or
        // scopeTempTablesToConnection when temp table operations are detected in the SQL. A stored procedure call is
        // never direct: under none each entry is sent as an unprepared RPC. If a parameter cannot be inlined as a
        // literal, nothing has been sent, and the batch is sent as unprepared RPCs instead.
        if (isDirectSqlExecution) {
            try {
                doExecuteExecMethodBatchCombined(batchCommand);
                return;
            } catch (SQLServerException e) {
                if (!retryRejectedDirectSqlAsRpc())
                    throw e;
                Arrays.fill(batchCommand.updateCounts, Statement.EXECUTE_FAILED);
            }
        } else if (isScopeTempTablesToConnectionMethod) {
            // scopeTempTablesToConnection is set but no temp table operations detected in
            // SQL, fall back to default prepexec method
            if (getStatementLogger().isLoggable(Level.FINER)) {
                getStatementLogger().finer(toString() + ": scopeTempTablesToConnection prepareMethod specified but "
                        + "no temporary table creation detected in SQL, falling back to prepexec method");
            }
        }

        if (loggerExternal.isLoggable(Level.FINER) && Util.isActivityTraceOn()) {
            loggerExternal.finer(toString() + ACTIVITY_ID + ActivityCorrelator.getCurrent().toString());
        }
        // Create the parameter array that we'll use for all the items in this batch.
        Parameter[] batchParam = new Parameter[inOutParam.length];

        TDSWriter tdsWriter = null;
        
        // Keep the legacy sample around the entire batch, including request construction and retries.
        try (PerformanceLog.Scope executeScope = PerformanceLog.createLegacyStatementExecuteScope(this, userSQL)) {
            try {
                while (numBatchesExecuted < numBatches) {
                    // Fill in the parameter values for this batch
                    Parameter[] paramValues = batchParamValues.get(numBatchesPrepared);
                    assert paramValues.length == batchParam.length;
                    System.arraycopy(paramValues, 0, batchParam, 0, paramValues.length);

                    boolean hasExistingTypeDefinitions = preparedTypeDefinitions != null;
                    boolean hasNewTypeDefinitions = buildPreparedStrings(batchParam, false);

                    if ((0 == numBatchesExecuted) && !isInternalEncryptionQuery && connection.isAEv2()
                            && !encryptionMetadataIsRetrieved) {
                        this.enclaveCEKs = connection.initEnclaveParameters(this, preparedSQL, preparedTypeDefinitions,
                                batchParam, parameterNames);
                        encryptionMetadataIsRetrieved = true;

                        /*
                         * fix an issue when inserting unicode into non-encrypted nchar column using setString() and AE is on
                         * one Connection
                         */
                        buildPreparedStrings(batchParam, true);

                        /*
                         * Save the crypto metadata retrieved for the first batch. We will re-use these for the rest of the
                         * batches.
                         */
                        for (Parameter aBatchParam : batchParam) {
                            cryptoMetaBatch.add(aBatchParam.cryptoMeta);
                        }
                    }

                    // Get the encryption metadata for the first batch only.
                    if ((0 == numBatchesExecuted) && (Util.shouldHonorAEForParameters(stmtColumnEncriptionSetting, connection))
                            && (0 < batchParam.length) && !isInternalEncryptionQuery && !encryptionMetadataIsRetrieved) {
                        encryptionMetadataIsRetrieved = true;
                        getParameterEncryptionMetadata(batchParam);

                        /*
                         * fix an issue when inserting unicode into non-encrypted nchar column using setString() and AE is on
                         * one Connection
                         */
                        buildPreparedStrings(batchParam, true);

                        /*
                         * Save the crypto metadata retrieved for the first batch. We will re-use these for the rest of the
                         * batches.
                         */
                        for (Parameter aBatchParam : batchParam) {
                            cryptoMetaBatch.add(aBatchParam.cryptoMeta);
                        }
                    } else {
                        // cryptoMetaBatch will be empty for non-AE connections/statements.
                        for (int i = 0; i < cryptoMetaBatch.size(); i++) {
                            batchParam[i].cryptoMeta = cryptoMetaBatch.get(i);
                        }
                    }

                    boolean needsPrepare = true;
                    // Retry execution if existing handle could not be re-used.
                    for (int attempt = 1; attempt <= 2; ++attempt) {
                        PerformanceLog.Scope serverCall = null;
                        try {

                            // If the command was interrupted, that means the TDS.PKT_CANCEL_REQ was sent to the server.
                            // Since the cancellation request was sent, stop processing the batch query and process the
                            // cancellation request and then return.
                            //
                            // Otherwise, if we do continue processing the batch query, in the case where a query requires
                            // prepexec/sp_prepare, the TDS request for prepexec/sp_prepare will be sent regardless of
                            // query cancellation. This will cause a TDS token error in the post processing when we
                            // close the query.
                            if (batchCommand.wasInterrupted()) {
                                ensureExecuteResultsReader(batchCommand.startResponse(getIsResponseBufferingAdaptive()));
                                startResults();
                                getNextResult(true);
                                return;
                            }

                            // A retry resends the batch starting with the first entry that has not been executed.
                            // batchParam still holds the values of the last entry written to the failed request, so
                            // the values and type definitions of the entry to resend have to be loaded again. Otherwise
                            // the last entry is sent in place of the first one and the first one is never sent. As for
                            // the first entry of a batch, the definitions are renewed once encryption metadata has been
                            // retrieved, so that a plaintext character parameter keeps its Unicode type.
                            if (1 < attempt) {
                                paramValues = batchParamValues.get(numBatchesPrepared);
                                System.arraycopy(paramValues, 0, batchParam, 0, paramValues.length);
                                hasNewTypeDefinitions = buildPreparedStrings(batchParam, encryptionMetadataIsRetrieved);
                                if (getStatementLogger().isLoggable(Level.FINER)) {
                                    getStatementLogger().finer(toString() + ": cached prepared statement handle was "
                                            + "rejected, resending batch from entry index " + numBatchesPrepared);
                                }
                            }

                            // Re-use handle if available, requires parameter definitions which are not available until here.
                            if (reuseCachedHandle(hasNewTypeDefinitions, 1 < attempt)) {
                                hasNewTypeDefinitions = false;
                            }

                            if (numBatchesExecuted < numBatchesPrepared) {
                                // assert null != tdsWriter;
                                tdsWriter.writeByte((byte) NBATCH_STATEMENT_DELIMITER);
                            } else {
                                resetForReexecute();
                                tdsWriter = batchCommand.startRequest(TDS.PKT_RPC);
                            }

                            // If we have to (re)prepare the statement then we must execute it so
                            // that we get back a (new) prepared statement handle to use to
                            // execute additional batches.
                            //
                            // We must always prepare the statement the first time through.
                            // But we may also need to reprepare the statement if, for example,
                            // the size of a batch's string parameter values changes such
                            // that repreparation is necessary.
                            ++numBatchesPrepared;
                            needsPrepare = doPrepExec(tdsWriter, batchParam, hasNewTypeDefinitions, hasExistingTypeDefinitions,
                                    batchCommand);
                            if (needsPrepare || numBatchesPrepared == numBatches) {
                                // End request build time tracking
                                endCreationToFirstPacketTracking();

                                serverCall = PerformanceLog.createScope(PerformanceLog.perfLoggerStatement, connection,
                                        getStatementID(), this, userSQL, PerformanceActivity.STATEMENT_SERVER_CALL);

                                // Track server roundtrip time
                                startFirstPacketToFirstResponseTracking();
                                try {
                                    ensureExecuteResultsReader(batchCommand.startResponse(getIsResponseBufferingAdaptive()));
                                } catch (SQLServerException e) {
                                    recordFirstResponseFailure(e);
                                    throw e;
                                } finally {
                                    endFirstPacketToFirstResponseTracking();
                                }

                                boolean retry = false;
                                while (numBatchesExecuted < numBatchesPrepared) {
                                    // NOTE:
                                    // When making changes to anything below, consider whether similar changes need
                                    // to be made to Statement batch execution.

                                    startResults();

                                    try {
                                        // Get the first result from the batch. If there is no result for this batch
                                        // then bail, leaving EXECUTE_FAILED in the current and remaining slots of
                                        // the update count array.
                                        if (!getNextResult(true))
                                            return;

                                        // If sp_prepare was executed, but a handle doesn't exist that means
                                        // the TDS response for sp_prepare has not been processed yet. Rather, it means
                                        // that another result was processed from a sp_execute query instead. Therefore, we
                                        // skip the if-block below and continue until the handle is set from the processed
                                        // sp_prepare TDS response.
                                        if (isSpPrepareExecuted && hasPreparedStatementHandle()) {
                                            isSpPrepareExecuted = false;
                                            resetForReexecute();
                                            tdsWriter = batchCommand.startRequest(TDS.PKT_RPC);
                                            buildExecParams(tdsWriter);
                                            sendParamsByRPC(tdsWriter, batchParam);

                                            serverCall.close();
                                            serverCall = PerformanceLog.createScope(PerformanceLog.perfLoggerStatement,
                                                    connection, getStatementID(), this, userSQL,
                                                    PerformanceActivity.STATEMENT_SERVER_CALL);

                                            // Track server roundtrip time for sp_execute
                                            startFirstPacketToFirstResponseTracking();
                                            try {
                                                ensureExecuteResultsReader(
                                                        batchCommand.startResponse(getIsResponseBufferingAdaptive()));
                                            } catch (SQLServerException e) {
                                                recordFirstResponseFailure(e);
                                                throw e;
                                            } finally {
                                                endFirstPacketToFirstResponseTracking();
                                            }

                                            startResults();
                                            if (!getNextResult(true))
                                                return;
                                        }

                                        // If the result is a ResultSet (rather than an update count) then throw an
                                        // exception for this result. The exception gets caught immediately below and
                                        // translated into (or added to) a BatchUpdateException.
                                        if (null != resultSet) {
                                            SQLServerException.makeFromDriverError(connection, this,
                                                    SQLServerException.getErrString("R_resultsetGeneratedForUpdate"), null,
                                                    false);
                                        }
                                    } catch (SQLServerException e) {
                                        serverCall.setException(e);
                                        // If the failure was severe enough to close the connection or roll back a
                                        // manual transaction, then propagate the error up as a SQLServerException
                                        // now, rather than continue with the batch.
                                        if (connection.isSessionUnAvailable() || connection.rolledBackTransaction())
                                            throw e;

                                        // Retry if invalid handle exception.
                                        if (retryBasedOnFailedReuseOfCachedHandle(e, attempt, needsPrepare, true)) {
                                            serverCall.close();
                                            serverCall = null;
                                            PerformanceLog.retryStatementAttempt(this, e, "invalid_handle_retry", userSQL);
                                            startCreationToFirstPacketTracking();
                                            // reset number of batches prepare
                                            numBatchesPrepared = numBatchesExecuted;
                                            retry = true;
                                            break;
                                        }

                                        // Otherwise, the connection is OK and the transaction is still intact,
                                        // so just record the failure for the particular batch item.
                                        updateCount = Statement.EXECUTE_FAILED;
                                        if (null == batchCommand.batchException) {
                                            batchCommand.batchException = e;
                                            serverCall.retainStatementBatchFailure(e);
                                        }

                                        String sqlState = batchCommand.batchException.getSQLState();
                                        if (null != sqlState
                                                && sqlState.equals(SQLState.STATEMENT_CANCELED.getSQLStateCode())) {
                                            processBatch();
                                            continue;
                                        }
                                    }

                                    // In batch execution, we have a special update count
                                    // to indicate that no information was returned
                                    batchCommand.updateCounts[numBatchesExecuted] = (-1 == updateCount) ? Statement.SUCCESS_NO_INFO
                                                                                                        : updateCount;

                                    processBatch();

                                    numBatchesExecuted++;
                                }
                                if (retry)
                                    continue;

                                // Only way to proceed with preparing the next set of batches is if
                                // we successfully executed the previously prepared set.
                                assert numBatchesExecuted == numBatchesPrepared;
                            }
                        } catch (SQLException e) {
                            recordRequestBuildFailure(e);
                            if (serverCall != null) {
                                serverCall.setException(e);
                            }
                            if (connection.isAEv2() && (e.getErrorCode() == SQLServerException.INVAID_ENCLAVE_SESSION_HANDLE_ERROR)) {
                                //If the exception received is as below then just invalidate the cache 
                                //code = '33195', SQL state = 'S0001': Internal enclave error. Enclave was provided with an invalid session handle. For more information, contact Customer Support Services..
                                //
                                connection.invalidateEnclaveSessionCache();
                            }
                            if (retryBasedOnFailedReuseOfCachedHandle(e, attempt, needsPrepare, true)
                                    && connection.isStatementPoolingEnabled()) {
                                // Reset number of batches prepared.
                                if (serverCall != null) {
                                    serverCall.close();
                                }
                                endCreationToFirstPacketTracking();
                                PerformanceLog.retryStatementAttempt(this, e, "invalid_handle_retry", userSQL);
                                startCreationToFirstPacketTracking();
                                numBatchesPrepared = numBatchesExecuted;
                                continue;
                            } else if (null != batchCommand.batchException) {
                                // if batch exception occurred, loop out to throw the initial batchException
                                numBatchesExecuted = numBatchesPrepared;
                                attempt++;
                                continue;
                            } else {
                                throw e;
                            }
                        } finally {
                            if (serverCall != null) {
                                serverCall.close();
                            }
                        }
                        break;
                    }
                }
            } catch (SQLServerException e) {
                executeScope.setException(e);
                throw e;
            }
        }
    }


    /**
     * Executes batch using EXEC method by combining all batch entries into a single
     * SQL script. For each batch entry, the entire userSQL is repeated with all
     * parameter markers replaced by their values, then all entries are
     * concatenated.
     * 
     * @param batchCommand the batch command context
     * @throws SQLServerException if execution fails
     */
    final void doExecuteExecMethodBatchCombined(PrepStmtBatchExecCmd batchCommand)
            throws SQLServerException {
        final int numBatches = batchParamValues.size();
        batchCommand.updateCounts = new long[numBatches];

        try {
            // Build the combined SQL script by repeating the entire userSQL for each batch
            StringBuilder sqlScript = new StringBuilder();

            for (int batchIdx = 0; batchIdx < numBatches; batchIdx++) {
                Parameter[] batchParams = batchParamValues.get(batchIdx);

                // Replace all parameter markers in the entire userSQL with values from this
                // batch
                String expandedSQL = replaceParameterMarkersWithValues(
                        userSQL, userSQLParamPositions, batchParams, false);

                sqlScript.append(expandedSQL);

                // End any trailing line comment before the separator and the next batch entry.
                if (batchIdx < numBatches - 1) {
                    sqlScript.append("\n;");
                }
            }

            // Execute the combined SQL script
            executedSqlDirectly = true;
            expectCursorOutParams = false;
            expectPrepStmtHandle = false;
            outParamIndexAdjustment = 0;
            TDSWriter tdsWriter = batchCommand.startRequest(TDS.PKT_QUERY);
            tdsWriter.writeString(sqlScript.toString());

            // End request build time tracking
            endCreationToFirstPacketTracking();

            // Track batch execution time
            try (PerformanceLog.Scope executeScope = PerformanceLog.createScope(
                    PerformanceLog.perfLoggerStatement,
                    connection,
                    getStatementID(),
                    this,
                    userSQL,
                    PerformanceActivity.STATEMENT_EXECUTE)) {
                try {
                    // Track server roundtrip time
                    startFirstPacketToFirstResponseTracking();
                    try {
                        ensureExecuteResultsReader(batchCommand.startResponse(getIsResponseBufferingAdaptive()));
                    } catch (SQLServerException e) {
                        recordFirstResponseFailure(e);
                        throw e;
                    } finally {
                        endFirstPacketToFirstResponseTracking();
                    }

                    // Initialize update counts to failed by default
                    for (int i = 0; i < numBatches; i++) {
                        batchCommand.updateCounts[i] = Statement.EXECUTE_FAILED;
                    }

                    // Counts are result positions, not parameter-set boundaries. Conditional DONE tokens can end
                    // a logical result before response EOF; keep inspecting even after all count slots are full.
                    int resultIndex = 0;
                    while (!batchCommand.getProcessedResponse()) {
                        boolean resultSetRejected = false;
                        startResults();
                        try {
                            if (!getNextResult(true))
                                continue;
                            if (null != resultSet) {
                                SQLServerResultSet batchResultSet = resultSet;
                                try {
                                    batchResultSet.discardFetchBufferWithErrors();
                                } finally {
                                    resultSet = null;
                                    batchResultSet.close();
                                }
                                resultSetRejected = true;
                                SQLServerException.makeFromDriverError(connection, this,
                                        SQLServerException.getErrString("R_resultsetGeneratedForUpdate"), null, false);
                            }
                            if (resultIndex < numBatches)
                                batchCommand.updateCounts[resultIndex] = (-1 == updateCount) ? Statement.SUCCESS_NO_INFO
                                                                                             : updateCount;
                        } catch (SQLServerException e) {
                            if (connection.isSessionUnAvailable() || connection.rolledBackTransaction()
                                    || SQLServerException.ERROR_QUERY_TIMEOUT == e.getDriverErrorCode()
                                    || SQLState.STATEMENT_CANCELED.getSQLStateCode().equals(e.getSQLState()))
                                throw e;

                            if (!resultSetRejected
                                    && SQLServerException.DRIVER_ERROR_FROM_DATABASE != e.getDriverErrorCode())
                                throw e;

                            if (resultIndex < numBatches)
                                batchCommand.updateCounts[resultIndex] = Statement.EXECUTE_FAILED;

                            if (null == batchCommand.batchException) {
                                batchCommand.batchException = e;
                                executeScope.retainStatementBatchFailure(e);
                            }
                        }
                        if (resultIndex < numBatches)
                            resultIndex++;
                    }
                    // executeBatch and executeLargeBatch turn batchException into a BatchUpdateException.
                } catch (SQLServerException e) {
                    executeScope.setException(e);
                    throw e;
                }
            }

        } catch (SQLException e) {
            throw new SQLServerException(e.getMessage(), e.getSQLState(), e.getErrorCode(), e);
        }
    }

    @Override
    public final void setUseFmtOnly(boolean useFmtOnly) throws SQLServerException {
        checkClosed();
        this.useFmtOnly = useFmtOnly;
    }

    @Override
    public final boolean getUseFmtOnly() throws SQLServerException {
        checkClosed();
        return this.useFmtOnly;
    }

    @Override
    public final void setCharacterStream(int parameterIndex, Reader reader) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setCharacterStream", new Object[] {parameterIndex, reader});
        checkClosed();
        setStream(parameterIndex, StreamType.CHARACTER, reader, JavaType.READER, DataTypes.UNKNOWN_STREAM_LENGTH);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setCharacterStream");
        }
    }

    @Override
    public final void setCharacterStream(int n, java.io.Reader reader, int length) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setCharacterStream", new Object[] {n, reader, length});
        checkClosed();
        setStream(n, StreamType.CHARACTER, reader, JavaType.READER, length);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setCharacterStream");
        }
    }

    @Override
    public final void setCharacterStream(int parameterIndex, Reader reader, long length) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setCharacterStream",
                    new Object[] {parameterIndex, reader, length});
        checkClosed();
        setStream(parameterIndex, StreamType.CHARACTER, reader, JavaType.READER, length);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setCharacterStream");
        }
    }

    @Override
    public final void setNCharacterStream(int parameterIndex, Reader value) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setNCharacterStream", new Object[] {parameterIndex, value});
        checkClosed();
        setStream(parameterIndex, StreamType.NCHARACTER, value, JavaType.READER, DataTypes.UNKNOWN_STREAM_LENGTH);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setNCharacterStream");
        }
    }

    @Override
    public final void setNCharacterStream(int parameterIndex, Reader value, long length) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setNCharacterStream",
                    new Object[] {parameterIndex, value, length});
        checkClosed();
        setStream(parameterIndex, StreamType.NCHARACTER, value, JavaType.READER, length);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setNCharacterStream");
        }
    }

    @Override
    public final void setRef(int i, java.sql.Ref x) throws SQLException {
        SQLServerException.throwNotSupportedException(connection, this);
    }

    @Override
    public final void setBlob(int i, java.sql.Blob x) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBlob", new Object[] {i, x});
        checkClosed();
        setValue(i, JDBCType.BLOB, x, JavaType.BLOB, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBlob");
        }
    }

    @Override
    public final void setBlob(int parameterIndex, InputStream inputStream) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBlob", new Object[] {parameterIndex, inputStream});
        checkClosed();
        setStream(parameterIndex, StreamType.BINARY, inputStream, JavaType.INPUTSTREAM,
                DataTypes.UNKNOWN_STREAM_LENGTH);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBlob");
        }
    }

    @Override
    public final void setBlob(int parameterIndex, InputStream inputStream, long length) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setBlob",
                    new Object[] {parameterIndex, inputStream, length});
        checkClosed();
        setStream(parameterIndex, StreamType.BINARY, inputStream, JavaType.INPUTSTREAM, length);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setBlob");
        }
    }

    @Override
    public final void setClob(int parameterIndex, java.sql.Clob clobValue) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setClob", new Object[] {parameterIndex, clobValue});
        checkClosed();
        setValue(parameterIndex, JDBCType.CLOB, clobValue, JavaType.CLOB, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setClob");
        }
    }

    @Override
    public final void setClob(int parameterIndex, Reader reader) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setClob", new Object[] {parameterIndex, reader});
        checkClosed();
        setStream(parameterIndex, StreamType.CHARACTER, reader, JavaType.READER, DataTypes.UNKNOWN_STREAM_LENGTH);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setClob");
        }
    }

    @Override
    public final void setClob(int parameterIndex, Reader reader, long length) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setClob", new Object[] {parameterIndex, reader, length});
        checkClosed();
        setStream(parameterIndex, StreamType.CHARACTER, reader, JavaType.READER, length);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setClob");
        }
    }

    @Override
    public final void setNClob(int parameterIndex, NClob value) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setNClob", new Object[] {parameterIndex, value});
        checkClosed();
        setValue(parameterIndex, JDBCType.NCLOB, value, JavaType.NCLOB, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setNClob");
        }
    }

    @Override
    public final void setNClob(int parameterIndex, Reader reader) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setNClob", new Object[] {parameterIndex, reader});
        checkClosed();
        setStream(parameterIndex, StreamType.NCHARACTER, reader, JavaType.READER, DataTypes.UNKNOWN_STREAM_LENGTH);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setNClob");
        }
    }

    @Override
    public final void setNClob(int parameterIndex, Reader reader, long length) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setNClob", new Object[] {parameterIndex, reader, length});
        checkClosed();
        setStream(parameterIndex, StreamType.NCHARACTER, reader, JavaType.READER, length);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setNClob");
        }
    }

    @Override
    public final void setArray(int i, java.sql.Array x) throws SQLException {
        SQLServerException.throwNotSupportedException(connection, this);
    }

    @Override
    public final void setDate(int n, java.sql.Date x, java.util.Calendar cal) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setDate", new Object[] {n, x, cal});
        checkClosed();
        setValue(n, JDBCType.DATE, x, JavaType.DATE, cal, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setDate");
        }
    }

    @Override
    public final void setDate(int n, java.sql.Date x, java.util.Calendar cal,
            boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setDate", new Object[] {n, x, cal, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.DATE, x, JavaType.DATE, cal, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setDate");
        }
    }

    @Override
    public final void setTime(int n, java.sql.Time x, java.util.Calendar cal) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setTime", new Object[] {n, x, cal});
        checkClosed();
        setValue(n, JDBCType.TIME, x, JavaType.TIME, cal, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setTime");
        }
    }

    @Override
    public final void setTime(int n, java.sql.Time x, java.util.Calendar cal,
            boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setTime", new Object[] {n, x, cal, forceEncrypt});
        checkClosed();
        setValue(n, JDBCType.TIME, x, JavaType.TIME, cal, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setTime");
        }
    }

    @Override
    public final void setTimestamp(int n, java.sql.Timestamp x, java.util.Calendar cal) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setTimestamp", new Object[] {n, x, cal});
        checkClosed();

        setValue(n, JDBCType.TIMESTAMP, x, JavaType.TIMESTAMP, cal, false);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setTimestamp");
        }
    }

    @Override
    public final void setTimestamp(int n, java.sql.Timestamp x, java.util.Calendar cal,
            boolean forceEncrypt) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setTimestamp", new Object[] {n, x, cal, forceEncrypt});
        checkClosed();

        setValue(n, JDBCType.TIMESTAMP, x, JavaType.TIMESTAMP, cal, forceEncrypt);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setTimestamp");
        }
    }

    @Override
    public final void setNull(int paramIndex, int sqlType, String typeName) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setNull", new Object[] {paramIndex, sqlType, typeName});
        checkClosed();
        if (microsoft.sql.Types.STRUCTURED == sqlType) {
            setObject(setterGetParam(paramIndex), null, JavaType.TVP, JDBCType.of(sqlType), null, null, false,
                    paramIndex, typeName);
        } else {
            setObject(setterGetParam(paramIndex), null, JavaType.OBJECT, JDBCType.of(sqlType), null, null, false,
                    paramIndex, typeName);
        }
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setNull");
        }
    }

    @Override
    public final ParameterMetaData getParameterMetaData(boolean forceRefresh) throws SQLServerException {

        SQLServerParameterMetaData pmd = this.connection.getCachedParameterMetadata(sqlTextCacheKey);

        if (!forceRefresh && null != pmd) {
            return pmd;
        } else {
            if (loggerExternal.isLoggable(Level.FINER)) {
                loggerExternal.entering(getClassNameLogging(), "getParameterMetaData");
            }
            checkClosed();
            pmd = new SQLServerParameterMetaData(this, userSQL);
            connection.registerCachedParameterMetadata(sqlTextCacheKey, pmd);
            if (loggerExternal.isLoggable(Level.FINER)) {
                loggerExternal.exiting(getClassNameLogging(), "getParameterMetaData", pmd);
            }
            return pmd;
        }
    }

    /* JDBC 3.0 */

    @Override
    public final ParameterMetaData getParameterMetaData() throws SQLServerException {
        return getParameterMetaData(false);
    }

    @Override
    public final void setURL(int parameterIndex, java.net.URL x) throws SQLException {
        SQLServerException.throwNotSupportedException(connection, this);
    }

    @Override
    public final void setRowId(int parameterIndex, RowId x) throws SQLException {
        SQLServerException.throwNotSupportedException(connection, this);
    }

    @Override
    public final void setSQLXML(int parameterIndex, SQLXML xmlObject) throws SQLException {
        if (loggerExternal.isLoggable(Level.FINER))
            loggerExternal.entering(getClassNameLogging(), "setSQLXML", new Object[] {parameterIndex, xmlObject});
        checkClosed();
        setSQLXMLInternal(parameterIndex, xmlObject);
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.exiting(getClassNameLogging(), "setSQLXML");
        }
    }

    @Override
    public final int executeUpdate(String sql) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "executeUpdate", sql);
        }
        MessageFormat form = new MessageFormat(
                SQLServerException.getErrString("R_cannotTakeArgumentsPreparedOrCallable"));
        Object[] msgArgs = {"executeUpdate()"};
        throw new SQLServerException(this, form.format(msgArgs), null, 0, false);
    }

    @Override
    public final boolean execute(String sql) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "execute", sql);
        }
        MessageFormat form = new MessageFormat(
                SQLServerException.getErrString("R_cannotTakeArgumentsPreparedOrCallable"));
        Object[] msgArgs = {"execute()"};
        throw new SQLServerException(this, form.format(msgArgs), null, 0, false);
    }

    @Override
    public final java.sql.ResultSet executeQuery(String sql) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "executeQuery", sql);
        }
        MessageFormat form = new MessageFormat(
                SQLServerException.getErrString("R_cannotTakeArgumentsPreparedOrCallable"));
        Object[] msgArgs = {"executeQuery()"};
        throw new SQLServerException(this, form.format(msgArgs), null, 0, false);
    }

    @Override
    public void addBatch(String sql) throws SQLServerException {
        if (loggerExternal.isLoggable(Level.FINER)) {
            loggerExternal.entering(getClassNameLogging(), "addBatch", sql);
        }
        MessageFormat form = new MessageFormat(
                SQLServerException.getErrString("R_cannotTakeArgumentsPreparedOrCallable"));
        Object[] msgArgs = {"addBatch()"};
        throw new SQLServerException(this, form.format(msgArgs), null, 0, false);
    }

    private void clearPrepStmtHandle() {
        prepStmtHandle = 0;
        cachedPreparedStatementHandle = null;
        if (getStatementLogger().isLoggable(Level.FINER)) {
            getStatementLogger().finer(toString() + " cleared cachedPrepStmtHandle!");
        }
    }

    /**
     * Formats a java.util.Date as yyyy-MM-dd HH:mm:ss.SSS in the default time zone. SimpleDateFormat is not
     * thread-safe, so a new instance is used per call instead of a shared static one.
     */
    private static String formatUtilDate(java.util.Date value) {
        return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US).format(value);
    }

    // OUT parameter marker for replaceParameterMarkers
    static final char[] OUT = { ' ', 'O', 'U', 'T' };

    /**
     * Replaces JDBC syntax parameter markers '?' with SQL Server parameter
     * markers @p1, @p2 etc...
     * 
     * @param sqlSrc
     *                            the source SQL string
     * @param paramPositions
     *                            the positions of parameter markers
     * @param params
     *                            the parameters
     * @param isReturnValueSyntax
     *                            whether this is return value syntax
     * @return the SQL string with replaced parameter markers
     */
    String replaceParameterMarkers(String sqlSrc, int[] paramPositions, Parameter[] params,
            boolean isReturnValueSyntax) {
        final int MAX_PARAM_NAME_LEN = 6;
        char[] sqlDst = new char[sqlSrc.length() + (params.length * (MAX_PARAM_NAME_LEN + OUT.length))
                + (params.length * 2)];
        int dstBegin = 0;
        int srcBegin = 0;
        int nParam = 0;

        int paramIndex = 0;
        while (true) {
            int srcEnd = (paramIndex >= paramPositions.length) ? sqlSrc.length() : paramPositions[paramIndex];
            sqlSrc.getChars(srcBegin, srcEnd, sqlDst, dstBegin);
            dstBegin += srcEnd - srcBegin;

            if (sqlSrc.length() == srcEnd)
                break;

            // Issue #2946: avoid injecting extra whitespace around the substituted @P<n>
            // marker, which broke exact-text matching used by SQL Server plan guides,
            // Query Store forced plans, sql_text-based auditing, etc.  PR #2192 added
            // unconditional padding to fix queries like "c1=?and c2=?" where the lack of
            // a separator caused "@P<n>and" to be parsed as a single identifier.  We
            // preserve that safety property by inserting a single space only when the
            // *next* source character would extend the @P<n> (or @P<n> OUT) token into a
            // longer identifier -- i.e. when it is a letter, digit, or underscore.  A
            // leading separator is never required because '@' cannot continue a
            // preceding token.
            dstBegin += SQLServerConnection.makeParamName(nParam++, sqlDst, dstBegin, false);
            srcBegin = srcEnd + 1;

            if (params[paramIndex++].isOutput() && (!isReturnValueSyntax || paramIndex > 1)) {
                System.arraycopy(OUT, 0, sqlDst, dstBegin, OUT.length);
                dstBegin += OUT.length;
            }

            if (srcBegin < sqlSrc.length() && Character.isJavaIdentifierPart(sqlSrc.charAt(srcBegin))) {
                sqlDst[dstBegin++] = ' ';
            }
        }

        return new String(sqlDst, 0, dstBegin);
    }

    // A marker right after SET <option>, TOP, or FETCH ABSOLUTE/RELATIVE is a position that accepts a constant or a
    // variable, not an expression.
    private static final java.util.regex.Pattern CONSTANT_ONLY_POSITION = java.util.regex.Pattern.compile(
            "(?:\\bSET\\s+\\w+|\\bTOP|\\bFETCH\\s+(?:ABSOLUTE|RELATIVE))\\s*$",
            java.util.regex.Pattern.CASE_INSENSITIVE);
    private static final java.util.regex.Pattern MODULE_DEFINITION = java.util.regex.Pattern.compile(
            "^\\s*(?:CREATE|ALTER)\\s+(?:OR\\s+ALTER\\s+)?(?:PROC|PROCEDURE|FUNCTION|TRIGGER)\\b",
            java.util.regex.Pattern.CASE_INSENSITIVE);
    // Matches RAISERROR as a whole T-SQL token; @, # and $ are identifier characters, so @RAISERROR or #RAISERROR do
    // not match.
    private static final java.util.regex.Pattern RAISERROR = java.util.regex.Pattern.compile(
            "(?<![\\p{L}\\p{M}\\p{N}_@#$])RAISERROR(?![\\p{L}\\p{M}\\p{N}_@#$])",
            java.util.regex.Pattern.CASE_INSENSITIVE);

    /**
     * Returns whether the SQL text before a parameter marker, counted from the previous marker, ends in a position that
     * does not accept a CAST expression, for example SET ROWCOUNT ?, TOP ? or FETCH ABSOLUTE ?. A Long keeps its plain
     * literal there. Comments and quoted text are ignored. Only the original SQL text between two markers is scanned,
     * never the substituted values.
     */
    private static boolean isConstantOnlyPosition(CharSequence sqlBefore) {
        return CONSTANT_ONLY_POSITION.matcher(blankCommentsAndQuotedText(sqlBefore)).find();
    }

    /**
     * Returns whether every Long in the SQL text keeps its plain literal instead of a CAST expression. This is the case
     * when the text creates or alters a procedure, function or trigger, whose body runs later and may pass a parameter
     * to EXEC. Comments and quoted text are ignored.
     */
    private static boolean keepsLongsPlain(String sql) {
        return MODULE_DEFINITION.matcher(blankCommentsAndQuotedText(sql)).find();
    }

    /**
     * Returns whether a parameter marker that follows the given SQL text, counted from the start of the batch, is an
     * argument of RAISERROR, whose arguments accept only constants and variables, so a Long keeps its plain literal
     * there. This holds between the opening and closing parenthesis of RAISERROR(...), and, for the old syntax without
     * parentheses, up to the end of the statement. Other parameters of the same batch are not affected. Comments and
     * quoted text are ignored.
     */
    private static boolean isInsideRaiserrorArguments(CharSequence sqlBefore) {
        String blanked = blankCommentsAndQuotedText(sqlBefore);
        java.util.regex.Matcher raiserror = RAISERROR.matcher(blanked);
        while (raiserror.find()) {
            int i = raiserror.end();
            while (i < blanked.length() && Character.isWhitespace(blanked.charAt(i))) {
                i++;
            }
            if (i < blanked.length() && '(' == blanked.charAt(i)) {
                int depth = 0;
                for (; i < blanked.length(); i++) {
                    char c = blanked.charAt(i);
                    if ('(' == c) {
                        depth++;
                    } else if (')' == c && 0 == --depth) {
                        break;
                    }
                }
                if (i >= blanked.length()) { // the argument list is still open at the marker
                    return true;
                }
            } else if (blanked.indexOf(';', i) < 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the SQL text with each comment replaced by a space, each quoted string replaced by a single {@code '} and
     * each quoted identifier ({@code "name"} or {@code [name]}) replaced by a single {@code "}, so the patterns above
     * and the procedure call scan only see SQL keywords and names. This is done with a character scan rather than a
     * regular expression because:
     * <ul>
     * <li>block comments may be nested, as in <code>/* a /* b *&#47; c *&#47;</code>, and end only at the matching
     * close;</li>
     * <li>comment characters inside quoted text, as in {@code '--'}, do not start a comment;</li>
     * <li>TOP or SET inside a comment or quoted text, as in {@code 'TOP'}, does not count.</li>
     * </ul>
     * A doubled closing quote inside quoted text is an escaped quote. An unterminated comment or quote runs to the end
     * of the text.
     *
     * @param sql
     *        the SQL text
     * @return the SQL text with comments and quoted text blanked out
     */
    static String blankCommentsAndQuotedText(CharSequence sql) {
        int len = sql.length();
        StringBuilder out = new StringBuilder(len);
        int i = 0;
        while (i < len) {
            char c = sql.charAt(i);
            if ('-' == c && i + 1 < len && '-' == sql.charAt(i + 1)) {
                // Line comment: runs to the end of the line.
                while (i < len && '\n' != sql.charAt(i) && '\r' != sql.charAt(i)) {
                    i++;
                }
                out.append(' ');
            } else if ('/' == c && i + 1 < len && '*' == sql.charAt(i + 1)) {
                // Block comment: each /* opens a level and each */ closes one; it ends when no level is open.
                int depth = 1;
                i += 2;
                while (i < len && depth > 0) {
                    if ('/' == sql.charAt(i) && i + 1 < len && '*' == sql.charAt(i + 1)) {
                        depth++;
                        i += 2;
                    } else if ('*' == sql.charAt(i) && i + 1 < len && '/' == sql.charAt(i + 1)) {
                        depth--;
                        i += 2;
                    } else {
                        i++;
                    }
                }
                out.append(' ');
            } else if ('\'' == c || '"' == c || '[' == c) {
                // Quoted text or a quoted identifier: runs to the closing quote; a doubled quote is part of the text.
                char close = ('[' == c) ? ']' : c;
                i++;
                while (i < len) {
                    if (close != sql.charAt(i)) {
                        i++;
                    } else if (i + 1 < len && close == sql.charAt(i + 1)) {
                        i += 2;
                    } else {
                        i++;
                        break;
                    }
                }
                out.append('\'' == c ? '\'' : '"');
            } else {
                out.append(c);
                i++;
            }
        }
        return out.toString();
    }

    /**
     * Replaces parameter markers '?' with actual parameter values for direct SQL
     * execution.
     * 
     * @param sqlSrc
     *                            the source SQL string
     * @param paramPositions
     *                            the positions of parameter markers
     * @param params
     *                            the parameters
     * @param isReturnValueSyntax
     *                            whether this is return value syntax
     * @return the SQL string with parameter values substituted
     * @throws SQLServerException
     *                            if an error occurs
     */
    String replaceParameterMarkersWithValues(String sqlSrc, int[] paramPositions, Parameter[] params,
            boolean isReturnValueSyntax) throws SQLServerException {

        // EXEC method: substitute actual parameter values directly into SQL
        if (params == null || params.length == 0) {
            return sqlSrc;
        }

        // Parameters that cannot be inlined as literals are rejected before anything is sent. This covers a single
        // execution and every entry of a batch.
        directSqlParameterRejected = false;
        for (int i = 0; i < params.length; i++) {
            checkDirectSqlParameter(params[i], i);
        }

        // Create exception before any memory allocation to avoid OOM during query
        // creation
        SQLServerException ex = new SQLServerException("Error during parameter replacement", null);

        try {
            StringBuilder result = new StringBuilder(sqlSrc.length() + params.length * 20);
            int srcBegin = 0;
            Boolean longsPlain = null; // evaluated once, and only when a Long is bound
            boolean mayHaveRaiserror = false;

            for (int paramIndex = 0; paramIndex < paramPositions.length; paramIndex++) {
                int srcEnd = paramPositions[paramIndex];

                // Append SQL text before this parameter marker
                result.append(sqlSrc, srcBegin, srcEnd);

                // Get parameter value and format it
                if (null == params[paramIndex] || !params[paramIndex].hasSetterDTV()) {
                    MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_valueNotSetForParameter"));
                    SQLServerException.makeFromDriverError(connection, this, form.format(new Object[] {paramIndex + 1}),
                            null, false);
                }
                Object value = params[paramIndex].getSetterValue();
                String literal;
                if (value instanceof Long && null == longsPlain) {
                    longsPlain = keepsLongsPlain(sqlSrc);
                    mayHaveRaiserror = RAISERROR.matcher(sqlSrc).find();
                }
                if (value instanceof Long && (longsPlain || isConstantOnlyPosition(sqlSrc.subSequence(srcBegin, srcEnd))
                        || (mayHaveRaiserror && isInsideRaiserrorArguments(sqlSrc.subSequence(0, srcEnd))))) {
                    literal = value.toString();
                } else {
                    literal = formatLiteralValue(params[paramIndex], value);
                }

                // A negative literal after '-' would otherwise start a '--' comment.
                if (literal.startsWith("-") && result.length() > 0 && '-' == result.charAt(result.length() - 1)) {
                    result.append(' ');
                }

                // Append formatted literal value
                result.append(literal);

                // Move past the '?' marker
                srcBegin = srcEnd + 1;

                // Keep an adjacent identifier character (for example '?and') from merging into the literal.
                if (srcBegin < sqlSrc.length() && Character.isJavaIdentifierPart(sqlSrc.charAt(srcBegin))) {
                    result.append(' ');
                }
            }

            // Append remaining SQL after last parameter
            result.append(sqlSrc, srcBegin, sqlSrc.length());
            return result.toString();
        } catch (SQLServerException e) {
            throw e;
        } catch (Exception e) {
            // Try to set the cause, but if OOM occurs even this may fail
            try {
                ex.initCause(e);
            } catch (Exception oom) {
            }
            throw ex;
        }
    }

    /**
     * Formats a parameter value as a T-SQL literal for direct SQL execution. In addition to the value itself, this
     * honors the setter's Calendar, a target JDBC type given to setObject, and a national character setter.
     *
     * @param param
     *        the parameter, may be null
     * @param value
     *        the setter value of the parameter
     * @return the formatted SQL literal string
     * @throws SQLException
     *         if an error occurs
     */
    private String formatLiteralValue(Parameter param, Object value) throws SQLException {
        if (null == param || null == value) {
            return formatLiteralValue(value, false);
        }

        boolean national = param.isNationalCharacterLiteral();
        JDBCType jdbcType = param.getJdbcType();

        // A Timestamp or LocalDateTime bound to a DATE target is sent as its date only, as typed binding sends it.
        if (JDBCType.DATE == jdbcType && (value instanceof java.sql.Timestamp
                || value instanceof java.time.LocalDateTime)) {
            java.time.LocalDate date;
            if (value instanceof java.time.LocalDateTime) {
                date = ((java.time.LocalDateTime) value).toLocalDate();
            } else {
                date = ((java.sql.Timestamp) value).toLocalDateTime().toLocalDate();
            }
            return "CAST('" + String.format(Locale.US, "%04d-%02d-%02d", date.getYear(), date.getMonthValue(),
                    date.getDayOfMonth()) + "' AS DATE)";
        }

        // A temporal value set with a Calendar is sent as the wall-clock time in the Calendar's time zone.
        DTV inputDTV = param.getInputDTV();
        Calendar calendar = (null != inputDTV) ? inputDTV.getCalendar() : null;
        if (null != calendar && (value instanceof java.sql.Timestamp || value instanceof java.sql.Time
                || value instanceof java.sql.Date)) {
            return formatTemporalInCalendar((java.util.Date) value, calendar);
        }

        // A LocalDateTime bound to a TIME target is sent as its time of day only, as typed binding sends it.
        if (JDBCType.TIME == jdbcType && value instanceof java.time.LocalDateTime) {
            value = ((java.time.LocalDateTime) value).toLocalTime();
        }

        // A LocalTime is sent as typed binding sends it. For a TIME target with sendTimeAsDatetime it is a datetime,
        // which holds milliseconds only: the nanoseconds are rounded half-up to the millisecond, and rounding past
        // midnight moves to the next day. Without sendTimeAsDatetime it is a time with 100 ns precision. For a
        // TIMESTAMP target it is a datetime2 on the base date, with the full fraction.
        if (value instanceof java.time.LocalTime) {
            java.time.LocalTime localTime = (java.time.LocalTime) value;
            if (JDBCType.TIME == jdbcType && connection.getSendTimeAsDatetime()) {
                long millis = (localTime.toNanoOfDay() + 500000) / 1000000;
                if (millis >= 86400000L) {
                    return "CAST('" + connection.baseYear() + "-01-02T00:00:00.000' AS DATETIME)";
                }
                java.time.LocalTime time = java.time.LocalTime.ofNanoOfDay(millis * 1000000);
                return castTimeLiteral(String.format(Locale.US, "%02d:%02d:%02d.%03d", time.getHour(),
                        time.getMinute(), time.getSecond(), time.getNano() / 1000000));
            } else if (JDBCType.TIME == jdbcType) {
                // A time(7) rounds to 100 ns, and stops at the end of the day instead of carrying into the next day.
                long ticks = Math.min((localTime.toNanoOfDay() + 50) / 100, 863999999999L);
                java.time.LocalTime time = java.time.LocalTime.ofNanoOfDay(ticks * 100);
                return castTimeLiteral(String.format(Locale.US, "%02d:%02d:%02d.%07d", time.getHour(),
                        time.getMinute(), time.getSecond(), time.getNano() / 100));
            } else if (JDBCType.TIMESTAMP == jdbcType) {
                return "CAST('" + connection.baseYear() + String.format(Locale.US, "-01-01T%02d:%02d:%02d.%09d",
                        localTime.getHour(), localTime.getMinute(), localTime.getSecond(), localTime.getNano())
                        + "' AS DATETIME2)";
            }
        }

        // An integral value with a character target type is sent as text. Typed binding does not switch integral values
        // to a national type, so the N prefix depends only on the target type, not on sendStringParametersAsUnicode.
        if (jdbcType.isTextual() && (value instanceof Byte || value instanceof Short || value instanceof Integer
                || value instanceof Long)) {
            return (national ? "N'" : "'") + value + "'";
        }

        // A string, long or double with a numeric target type is converted to that type, so a long bound as INTEGER
        // keeps int semantics instead of being sent as bigint, and a double bound as INTEGER keeps int semantics
        // instead of float. A double literal is already a float, so float targets need no conversion.
        if (value instanceof String || value instanceof Long || value instanceof Double) {
            String numericType = getNumericLiteralType(jdbcType);
            if (null != numericType && !(value instanceof Double && "FLOAT".equals(numericType))) {
                String text = (value instanceof Long) ? value.toString() : formatLiteralValue(value, national);
                return "CAST(" + text + " AS " + numericType + ")";
            }
        }

        // A long or double with a decimal target type is converted to decimal(38, scale), the type declared by typed
        // binding. Typed binding declares a double with a scale of at least 4.
        if ((value instanceof Long || value instanceof Double)
                && (JDBCType.DECIMAL == jdbcType || JDBCType.NUMERIC == jdbcType)) {
            Integer targetScale = (null != inputDTV) ? inputDTV.getScale() : null;
            int maxPrecision = SQLServerConnection.MAX_DECIMAL_PRECISION;
            int scale = (null == targetScale) ? 0 : targetScale;
            if (value instanceof Double) {
                scale = Math.max(scale, 4);
            }
            scale = Math.max(0, Math.min(scale, maxPrecision));
            String text = (value instanceof Long) ? value.toString() : formatLiteralValue(value, national);
            return "CAST(" + text + " AS DECIMAL(" + maxPrecision + "," + scale + "))";
        }

        return formatLiteralValue(value, national);
    }

    String formatLiteralValue(Object value) throws SQLException {
        return formatLiteralValue(value, false);
    }

    private String formatLiteralValue(Object value, boolean national) throws SQLException {
        String stringPrefix = (national || connection.sendStringParametersAsUnicode()) ? "N'" : "'";

        if (value instanceof java.math.BigDecimal) {
            // Use toPlainString() to avoid scientific notation
            java.math.BigDecimal bd = (java.math.BigDecimal) value;
            String plainStr = bd.toPlainString();
            int precision = bd.precision();
            int scale = bd.scale();

            if (precision <= 18 && scale <= 6) {
                return plainStr;
            }

            // Need explicit CAST for high precision numbers
            // Clamp to SQL Server limits: decimal(38, min(scale, 38))
            // Ensure scale <= precision
            int sqlPrecision = Math.min(precision, 38);
            int sqlScale = Math.min(Math.min(scale, 38), sqlPrecision);
            return "CAST(" + plainStr + " AS DECIMAL(" + sqlPrecision + "," + sqlScale + "))";
        } else if (value instanceof java.sql.Date) {
            return "CAST('" + escapeSQLString(value.toString()) + "' AS DATE)";
        } else if (value instanceof java.sql.Time) {
            return castTimeLiteral(formatTime((java.sql.Time) value));
        } else if (value instanceof java.sql.Timestamp) {
            return "CAST('" + escapeSQLString(value.toString()) + "' AS DATETIME2)";
        } else if (value instanceof java.util.Date) {
            return "CAST('" + escapeSQLString(formatUtilDate((java.util.Date) value)) + "' AS DATETIME2)";
        } else if (value instanceof microsoft.sql.DateTimeOffset) {
            java.time.OffsetDateTime dateTime = ((microsoft.sql.DateTimeOffset) value).getOffsetDateTime();
            return "CAST('" + String.format(Locale.US, "%04d-%02d-%02dT%02d:%02d:%02d.%07d%s", dateTime.getYear(),
                    dateTime.getMonthValue(), dateTime.getDayOfMonth(), dateTime.getHour(), dateTime.getMinute(),
                    dateTime.getSecond(), dateTime.getNano() / 100, dateTime.getOffset().getId())
                    + "' AS DATETIMEOFFSET)";
        } else if (value instanceof java.time.OffsetDateTime) {
            return "CAST('"
                    + java.time.format.DateTimeFormatter.ISO_OFFSET_DATE_TIME.format((java.time.OffsetDateTime) value)
                    + "' AS DATETIMEOFFSET)";
        } else if (value instanceof java.time.LocalDateTime) {
            // LocalDateTime.toString() drops zero seconds (13:14), which SQL Server rejects, so write every field.
            java.time.LocalDateTime dateTime = (java.time.LocalDateTime) value;
            return "CAST('" + String.format(Locale.US, "%04d-%02d-%02dT%02d:%02d:%02d.%09d", dateTime.getYear(),
                    dateTime.getMonthValue(), dateTime.getDayOfMonth(), dateTime.getHour(), dateTime.getMinute(),
                    dateTime.getSecond(), dateTime.getNano()) + "' AS DATETIME2)";
        } else if (value instanceof Long) {
            // An integer literal is typed as int, so keep bigint semantics in expressions.
            return "CAST(" + value + " AS BIGINT)";
        }

        if (value == null) {
            return "NULL";
        } else if (value instanceof String) {
            return stringPrefix + escapeSQLString((String) value) + "'";
        } else if (value instanceof Character) {
            return stringPrefix + escapeSQLString(value.toString()) + "'";
        } else if (value instanceof Boolean) {
            return ((Boolean) value) ? "1" : "0";
        } else if (value instanceof Byte || value instanceof Short || value instanceof Integer
                || value instanceof Long) {
            return value.toString();
        } else if (value instanceof Float) {
            // Float and Double need special handling to avoid precision loss and scientific
            // notation
            Float f = (Float) value;
            // Handle special float values that cannot be converted to BigDecimal
            if (f.isInfinite() || f.isNaN()) {
                return stringPrefix + escapeSQLString(f.toString()) + "'";
            }
            // Convert Float to BigDecimal for precise representation
            return new java.math.BigDecimal(value.toString()).toPlainString();
        } else if (value instanceof Double) {
            Double d = (Double) value;
            // Handle special double values that cannot be converted to BigDecimal
            if (d.isInfinite() || d.isNaN()) {
                return stringPrefix + escapeSQLString(d.toString()) + "'";
            }
            // Send a float literal in E notation. A plain decimal literal is typed as numeric, which cannot hold
            // values beyond 38 digits.
            String text = d.toString();
            return text.indexOf('E') >= 0 ? text : text + "E0";
        } else if (value instanceof byte[]) {
            return bytesToHexLiteral((byte[]) value);
        } else if (value instanceof Blob) {
            Blob b = (Blob) value;
            int len = (int) b.length();
            byte[] bytes = b.getBytes(1, len);
            return bytesToHexLiteral(bytes);
        } else if (value instanceof Clob) {
            Clob c = (Clob) value;
            String s = c.getSubString(1, (int) c.length());
            return stringPrefix + escapeSQLString(s) + "'";
        } else {
            // fallback
            return stringPrefix + escapeSQLString(value.toString()) + "'";
        }
    }

    /**
     * Formats a java.sql.Time as HH:mm:ss, followed by the milliseconds when they are not zero.
     */
    private static String formatTime(java.sql.Time time) {
        String text = time.toString();
        long millis = Math.floorMod(time.getTime(), 1000L);
        return (0 == millis) ? text : text + String.format(Locale.US, ".%03d", millis);
    }

    /**
     * Converts a time of day to the type used by typed binding: datetime on 1970-01-01 when sendTimeAsDatetime is
     * set, so milliseconds are rounded to datetime precision, and time otherwise.
     */
    private String castTimeLiteral(String time) {
        if (connection.getSendTimeAsDatetime()) {
            return "CAST('" + connection.baseYear() + "-01-01T" + escapeSQLString(time) + "' AS DATETIME)";
        }
        return "CAST('" + escapeSQLString(time) + "' AS TIME)";
    }

    /**
     * Formats a java.sql.Date, Time, or Timestamp as the wall-clock date and time in the Calendar's time zone.
     */
    private String formatTemporalInCalendar(java.util.Date value, Calendar calendar) {
        GregorianCalendar cal = new GregorianCalendar(calendar.getTimeZone(), Locale.US);
        cal.setTimeInMillis(value.getTime());
        String date = String.format(Locale.US, "%04d-%02d-%02d", cal.get(Calendar.YEAR), cal.get(Calendar.MONTH) + 1,
                cal.get(Calendar.DAY_OF_MONTH));
        String time = String.format(Locale.US, "%02d:%02d:%02d", cal.get(Calendar.HOUR_OF_DAY),
                cal.get(Calendar.MINUTE), cal.get(Calendar.SECOND));

        if (value instanceof java.sql.Timestamp) {
            String nanos = String.format(Locale.US, "%09d", ((java.sql.Timestamp) value).getNanos())
                    .replaceAll("(\\d)0+$", "$1");
            return "CAST('" + date + " " + time + "." + nanos + "' AS DATETIME2)";
        } else if (value instanceof java.sql.Time) {
            int millis = cal.get(Calendar.MILLISECOND);
            return castTimeLiteral((0 == millis) ? time : time + String.format(Locale.US, ".%03d", millis));
        }
        return "CAST('" + date + "' AS DATE)";
    }

    /**
     * Returns the SQL Server type used to convert a string literal to a numeric target JDBC type, or null if the
     * target type is not numeric.
     */
    private static String getNumericLiteralType(JDBCType jdbcType) {
        switch (jdbcType) {
            case BIT:
            case BOOLEAN:
                return "BIT";
            case TINYINT:
                return "TINYINT";
            case SMALLINT:
                return "SMALLINT";
            case INTEGER:
                return "INT";
            case BIGINT:
                return "BIGINT";
            case MONEY:
            case SMALLMONEY: // Non-encrypted typed binding declares SMALLMONEY as money.
                return "MONEY";
            case REAL: // Typed binding declares REAL as float.
            case FLOAT:
            case DOUBLE:
                return "FLOAT";
            default:
                return null;
        }
    }

    private String escapeSQLString(String s) {
        if (s == null || s.isEmpty()) {
            return "";
        }
        // double single quotes
        return s.replace("'", "''");
    }

    private String bytesToHexLiteral(byte[] bytes) {
        if (bytes == null || bytes.length == 0)
            return "0x";
        StringBuilder sb = new StringBuilder(bytes.length * 2 + 2);
        sb.append("0x");
        for (byte b : bytes) {
            sb.append(String.format("%02X", b));
        }
        return sb.toString();
    }
}
