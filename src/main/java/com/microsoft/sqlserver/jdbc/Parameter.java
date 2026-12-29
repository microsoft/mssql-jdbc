/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.ResultSet;
import java.text.MessageFormat;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.util.Calendar;
import java.util.Locale;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;

import microsoft.sql.Vector;

/**
 * Parameter represents a JDBC parameter value that is supplied with a prepared or callable statement or an updatable
 * result set. Parameter is JDBC type specific and is capable of representing any Java native type as well as a number
 * of Java object types including binary and character streams.
 */

final class Parameter {
    private static final Logger logger = Logger.getLogger("com.microsoft.sqlserver.jdbc.internals.Parameter");

    // Value type info for OUT parameters (excluding return status)
    private TypeInfo typeInfo;

    // For unencrypted parameters cryptometa will be null. For encrypted parameters it will hold encryption metadata.
    CryptoMetadata cryptoMeta = null;

    TypeInfo getTypeInfo() {
        return typeInfo;
    }

    final CryptoMetadata getCryptoMetadata() {
        return cryptoMeta;
    }

    private boolean shouldHonorAEForParameter = false;
    private boolean userProvidesPrecision = false;
    private boolean userProvidesScale = false;

    // The parameter type definition
    private String typeDefinition = null;
    boolean renewDefinition = false;

    // updated if sendStringParametersAsUnicode=true for setNString, setNCharacterStream, and setNClob methods
    private JDBCType jdbcTypeSetByUser = null;

    // set length of value for variable length type (String)
    private int valueLength = 0;

    // Direct SQL execution only: the JDBC type requested by the setter, before character values are re-tagged as
    // national types for literal formatting. A national type keeps the N prefix on the literal.
    private JDBCType directSqlSetterType = null;

    private boolean forceEncryption = false;

    // The java.sql.Types value passed to defineParameterType(). Non-zero indicates
    // defineParameterType() was called for this parameter. Used to validate that the
    // setter's JDBC type family (character vs binary) matches what was declared.
    private int defineParameterTypeSqlType = 0;

    // The maxLength value passed to defineParameterType(). Stored separately from
    // valueLength so it cannot be misinterpreted as numeric precision by the
    // DECIMAL/NUMERIC type-definition logic (which checks userProvidesPrecision).
    private int defineParameterTypeLengthHint = 0;

    private LengthHistory lengthHistory;
    private JDBCType lengthHistoryJdbcType = JDBCType.UNKNOWN;

    LengthHistory getLengthHistory() {
        return lengthHistory;
    }

    /**
     * Observed lengths for one ordinal, independent of DTV values, explicit hints and AE valueLength.
     * Call only when resolving a connection-default declaration, with lengths in the effective type's units.
     */
    static final class LengthHistory {
        private int varcharLength;
        private int nvarcharLength;
        private int varbinaryLength;

        int resolveLength(JDBCType effectiveType, int floor, int actualLength) {
            assert floor >= 0;
            assert actualLength >= 0;
            if (0 == floor) {
                return 0;
            }

            switch (effectiveType) {
                case CHAR:
                case VARCHAR:
                    varcharLength = Math.max(varcharLength, actualLength);
                    return Math.max(floor, varcharLength);
                case NCHAR:
                case NVARCHAR:
                    nvarcharLength = Math.max(nvarcharLength, actualLength);
                    return Math.max(floor, nvarcharLength);
                case BINARY:
                case VARBINARY:
                    varbinaryLength = Math.max(varbinaryLength, actualLength);
                    return Math.max(floor, varbinaryLength);
                default:
                    return 0;
            }
        }
    }

    void setDefineParameterTypeSqlType(int sqlType) {
        this.defineParameterTypeSqlType = sqlType;
    }

    void setDefineParameterTypeLengthHint(int lengthHint) {
        this.defineParameterTypeLengthHint = lengthHint;
    }

    /**
     * Validates that the setter's JDBC type is in the same type family (character or binary)
     * as the type declared via defineParameterType(). This prevents misuse where, for example,
     * a parameter declared as VARCHAR(100) is then populated with setBytes (binary family).
     *
     * Types outside the character/binary families (e.g. INTEGER, DECIMAL) are allowed through
     * without error — defineParameterType only constrains character/binary declarations.
     */
    private void validateSetterTypeFamily(JDBCType setterJdbcType,
            SQLServerConnection con) throws SQLServerException {
        // Determine declared family
        boolean declaredIsCharacter;
        boolean declaredIsBinary;
        switch (defineParameterTypeSqlType) {
            case java.sql.Types.VARCHAR:
            case java.sql.Types.CHAR:
            case java.sql.Types.NVARCHAR:
            case java.sql.Types.NCHAR:
                declaredIsCharacter = true;
                declaredIsBinary = false;
                break;
            case java.sql.Types.VARBINARY:
            case java.sql.Types.BINARY:
                declaredIsCharacter = false;
                declaredIsBinary = true;
                break;
            default:
                return; // Not a constrained family
        }

        // Determine setter family
        boolean setterIsCharacter;
        boolean setterIsBinary;
        switch (setterJdbcType) {
            case CHAR:
            case VARCHAR:
            case NCHAR:
            case NVARCHAR:
            case LONGVARCHAR:
            case LONGNVARCHAR:
            case CLOB:
            case NCLOB:
                setterIsCharacter = true;
                setterIsBinary = false;
                break;
            case BINARY:
            case VARBINARY:
            case LONGVARBINARY:
            case BLOB:
                setterIsCharacter = false;
                setterIsBinary = true;
                break;
            default:
                // Setter is neither character nor binary (e.g. setNull with INTEGER).
                // Allow it — the mismatch will surface at execution time if inappropriate.
                return;
        }

        if (declaredIsCharacter && setterIsBinary) {
            MessageFormat form = new MessageFormat(
                    SQLServerException.getErrString("R_defineParameterTypeTypeMismatch"));
            Object[] msgArgs = {"binary", "character"};
            SQLServerException.makeFromDriverError(con, this, form.format(msgArgs), null, false);
        } else if (declaredIsBinary && setterIsCharacter) {
            MessageFormat form = new MessageFormat(
                    SQLServerException.getErrString("R_defineParameterTypeTypeMismatch"));
            Object[] msgArgs = {"character", "binary"};
            SQLServerException.makeFromDriverError(con, this, form.format(msgArgs), null, false);
        }
    }

    Parameter(boolean honorAE) {
        shouldHonorAEForParameter = honorAE;
    }

    Parameter(boolean honorAE, boolean trackLengthHistory) {
        this(honorAE);
        if (trackLengthHistory && !honorAE) {
            lengthHistory = new LengthHistory();
        }
    }

    // Flag set to true if this is a registered OUTPUT parameter.
    boolean isOutput() {
        return null != registeredOutDTV;
    }

    // Since a parameter can have only one type definition for both sending its value to the server (IN)
    // and getting its value from the server (OUT), we use the JDBC type of the IN parameter value if there
    // is one; otherwise we use the registered OUT param JDBC type.
    JDBCType getJdbcType() {
        return (null != inputDTV) ? inputDTV.getJdbcType() : JDBCType.UNKNOWN;
    }

    /**
     * Returns the `inputDTV` instance of the parameter
     *
     * @return inputDTV
     */
    DTV getInputDTV() {
        return this.inputDTV;
    }

    /**
     * Returns true if, for direct SQL execution, the setter requested a national character type.
     *
     * @return Per the description.
     */
    boolean isNationalCharacterLiteral() {
        return JDBCType.NCHAR == directSqlSetterType || JDBCType.NVARCHAR == directSqlSetterType
                || JDBCType.LONGNVARCHAR == directSqlSetterType || JDBCType.NCLOB == directSqlSetterType;
    }

    /**
     * Restores normal RPC binding after direct SQL execution promoted a character value for literal formatting.
     * Rebuilds the DTV to apply the usual encoding conversions without mutating values shared with batch entries.
     */
    void restoreRpcType(SQLServerConnection con) throws SQLServerException {
        if (null == directSqlSetterType) {
            return;
        }
        if (null != setterDTV && !con.sendStringParametersAsUnicode()
                && directSqlSetterType != setterDTV.getJdbcType()) {
            DTV rpcDTV = new DTV();
            rpcDTV.setValue(con.getDatabaseCollation(), directSqlSetterType, setterDTV.getSetterValue(),
                    setterDTV.getJavaType(), setterDTV.getStreamSetterArgs(), setterDTV.getCalendar(),
                    setterDTV.getScale(), con, forceEncryption);
            rpcDTV.sendStringParametersAsUnicode = false;
            inputDTV = setterDTV = rpcDTV;
            typeDefinition = null;
        }
        directSqlSetterType = null;
    }

    /**
     * Used when sendStringParametersAsUnicode=true to derive the appropriate National Character Set JDBC type
     * corresponding to the specified JDBC type.
     */
    private static JDBCType getSSPAUJDBCType(JDBCType jdbcType) {
        switch (jdbcType) {
            case CHAR:
                return JDBCType.NCHAR;
            case VARCHAR:
                return JDBCType.NVARCHAR;
            case LONGVARCHAR:
                return JDBCType.LONGNVARCHAR;
            case CLOB:
                return JDBCType.NCLOB;
            default:
                return jdbcType;
        }
    }

    // For parameters whose underlying type is not represented by a JDBC type
    // the transport type reflects how the value is sent to the
    // server (e.g. JDBCType.CHAR for GUID parameters).
    void registerForOutput(JDBCType jdbcType, SQLServerConnection con) throws SQLServerException {
        // DateTimeOffset is not supported with SQL Server versions earlier than Katmai
        if (JDBCType.DATETIMEOFFSET == jdbcType && !con.isKatmaiOrLater()) {
            throw new SQLServerException(SQLServerException.getErrString("R_notSupported"),
                    SQLState.DATA_EXCEPTION_NOT_SPECIFIC, DriverError.NOT_SET, null);
        }

        // sendStringParametersAsUnicode
        // If set to true, this connection property tells the driver to send textual parameters
        // to the server as Unicode rather than MBCS. This is accomplished here by re-tagging
        // the value with the appropriate corresponding Unicode type.
        if (con.sendStringParametersAsUnicode()) {

            if (shouldHonorAEForParameter) {
                setJdbcTypeSetByUser(jdbcType);
            }

            jdbcType = getSSPAUJDBCType(jdbcType);
        }

        registeredOutDTV = new DTV();
        registeredOutDTV.setJdbcType(jdbcType);

        if (null == setterDTV)
            inputDTV = registeredOutDTV;

        resetOutputValue();
    }

    int scale = 0;

    // Scale requested for a DECIMAL and NUMERIC OUT parameter. If the OUT parameter
    // is also non-null IN parameter, the scale will be the larger of this value and
    // the value of the IN parameter's scale.
    private int outScale = 4;

    int getOutScale() {
        return outScale;
    }

    void setOutScale(int outScale) {
        this.outScale = outScale;
        userProvidesScale = true;
    }

    // The parameter name
    private String name;
    private String schemaName;

    /*
     * The different DTVs representing the parameter's value: getterDTV - The OUT value, if set, of the parameter after
     * execution. This is the value retrieved by CallableStatement getter methods. registeredOutDTV - The "IN" value
     * corresponding to a SQL NULL with a JDBC type that was passed to the CallableStatement.registerOutParameter
     * method. Since SQL Server does not directly support OUT-only parameters (just IN and IN/OUT), the driver sends a
     * null IN value for an OUT parameter, unless the application set an input value (setterDTV) as well. setterDTV -
     * The IN value, if set, of the parameter. This is the value set by PreparedStatement and CallableStatement setter
     * methods. inputDTV - If set, refers to either setterDTV or registeredOutDTV depending on whether the parameter is
     * IN, IN/OUT, or OUT-only. If cleared (i.e. set to null), it means that no value is set for the parameter and that
     * execution of the PreparedStatement or CallableStatement should throw a "parameter not set" exception. Note that
     * if the parameter value is a stream, the driver consumes its contents it at execution and clears inputDTV and
     * setterDTV so that the application must reset the parameter prior to the next execution to avoid getting a
     * "parameter not set" exception.
     */
    private DTV getterDTV;
    private DTV registeredOutDTV = null;
    private DTV setterDTV = null;
    private DTV inputDTV = null;

    /**
     * Clones this Parameter object for use in a batch.
     *
     * The clone method creates a shallow clone of the Parameter object. That is, the cloned instance references all of
     * the same internal objects and state as the original.
     *
     * Note: this method is purposely NOT the Object.clone() method, as that method has specific requirements and
     * semantics that we don't need here.
     */
    final Parameter cloneForBatch() {
        Parameter clonedParam = new Parameter(shouldHonorAEForParameter);
        clonedParam.typeInfo = typeInfo;
        clonedParam.typeDefinition = typeDefinition;
        clonedParam.outScale = outScale;
        clonedParam.name = name;
        clonedParam.getterDTV = getterDTV;
        clonedParam.registeredOutDTV = registeredOutDTV;
        clonedParam.setterDTV = setterDTV;
        clonedParam.inputDTV = inputDTV;
        clonedParam.cryptoMeta = cryptoMeta;
        clonedParam.forceEncryption = forceEncryption;
        clonedParam.jdbcTypeSetByUser = jdbcTypeSetByUser;
        clonedParam.valueLength = valueLength;
        clonedParam.directSqlSetterType = directSqlSetterType;
        clonedParam.userProvidesPrecision = userProvidesPrecision;
        clonedParam.userProvidesScale = userProvidesScale;
        clonedParam.defineParameterTypeSqlType = defineParameterTypeSqlType;
        clonedParam.defineParameterTypeLengthHint = defineParameterTypeLengthHint;
        // Initialize on the original parameter so all snapshots share the same observations.
        clonedParam.lengthHistory = lengthHistory;
        clonedParam.lengthHistoryJdbcType = lengthHistoryJdbcType;
        return clonedParam;
    }

    /**
     * Skip value.
     */
    final void skipValue(TDSReader tdsReader, boolean isDiscard) throws SQLServerException {
        if (null == getterDTV)
            getterDTV = new DTV();

        deriveTypeInfo(tdsReader);

        getterDTV.skipValue(typeInfo, tdsReader, isDiscard);
    }

    /**
     * Skip value.
     */
    final void skipRetValStatus(TDSReader tdsReader) throws SQLServerException {

        StreamRetValue srv = new StreamRetValue();
        srv.setFromTDS(tdsReader);
    }

    // Clear an INPUT parameter value
    void clearInputValue() {
        setterDTV = null;
        inputDTV = registeredOutDTV;
    }

    // reset output value for re -execution
    // if there was old value reset it to a new DTV
    void resetOutputValue() {
        getterDTV = null;
        typeInfo = null;
    }

    void deriveTypeInfo(TDSReader tdsReader) throws SQLServerException {
        if (null == typeInfo) {
            typeInfo = TypeInfo.getInstance(tdsReader, true);

            if (shouldHonorAEForParameter && typeInfo.isEncrypted()) {
                // In this case, method getCryptoMetadata(tdsReader) retrieves baseTypeInfo without cryptoMetadata,
                // so save cryptoMetadata first.
                CekTableEntry cekEntry = cryptoMeta.getCekTableEntry();
                cryptoMeta = (new StreamRetValue()).getCryptoMetadata(tdsReader);
                cryptoMeta.setCekTableEntry(cekEntry);
            }
        }
    }

    void setFromReturnStatus(int returnStatus, SQLServerConnection con) throws SQLServerException {
        if (null == getterDTV)
            getterDTV = new DTV();

        getterDTV.setValue(null, JDBCType.INTEGER, returnStatus, JavaType.INTEGER, null, null, null, con,
                getForceEncryption());
    }

    void setValue(JDBCType jdbcType, Object value, JavaType javaType, StreamSetterArgs streamSetterArgs,
            Calendar calendar, Integer precision, Integer scale, SQLServerConnection con, boolean forceEncrypt,
            SQLServerStatementColumnEncryptionSetting stmtColumnEncriptionSetting, int parameterIndex, String userSQL,
            String tvpName, boolean isDirectSqlExecution) throws SQLServerException {

        if (shouldHonorAEForParameter) {
            userProvidesPrecision = false;
            userProvidesScale = false;

            if (null != precision) {
                userProvidesPrecision = true;
            }

            if (null != scale) {
                userProvidesScale = true;
            }

            // for encrypted tinyint, we need to convert short value to byte value,
            // otherwise it would be sent as smallint
            // Also, for setters, we are able to send tinyint to smallint
            // However, for output parameter, it might cause error.
            if (!isOutput() && ((JavaType.SHORT == javaType)
                    && ((JDBCType.TINYINT == jdbcType) || (JDBCType.SMALLINT == jdbcType)))) {
                // value falls in the TINYINT range
                if (((Short) value) >= 0 && ((Short) value) <= 255) {
                    value = ((Short) value).byteValue();
                    javaType = JavaType.of(value);
                    jdbcType = javaType.getJDBCType(SSType.UNKNOWN, jdbcType);
                }
                // value falls outside tinyint range. Throw an error if the user intends to send as tinyint.
                else {
                    // This is for cases like setObject(1, Short.valueOf("-1"), java.sql.Types.TINYINT);
                    if (JDBCType.TINYINT == jdbcType) {
                        MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_InvalidDataForAE"));
                        Object[] msgArgs = {javaType.toString().toLowerCase(Locale.ENGLISH),
                                jdbcType.toString().toLowerCase(Locale.ENGLISH)};
                        throw new SQLServerException(form.format(msgArgs), null);
                    }
                }
            }
        }

        // forceEncryption is true, shouldhonorae is false
        if (forceEncrypt && !Util.shouldHonorAEForParameters(stmtColumnEncriptionSetting, con)) {

            MessageFormat form = new MessageFormat(
                    SQLServerException.getErrString("R_ForceEncryptionTrue_HonorAEFalse"));
            Object[] msgArgs = {parameterIndex, userSQL};
            SQLServerException.makeFromDriverError(con, this, form.format(msgArgs), null, true);

        }

        // DateTimeOffset is not supported with SQL Server versions earlier than Katmai
        if ((JDBCType.DATETIMEOFFSET == jdbcType || JavaType.DATETIMEOFFSET == javaType) && !con.isKatmaiOrLater()) {
            throw new SQLServerException(SQLServerException.getErrString("R_notSupported"),
                    SQLState.DATA_EXCEPTION_NOT_SPECIFIC, DriverError.NOT_SET, null);
        }

        if (JavaType.TVP == javaType) {
            TVP tvpValue;
            if (null == value) {
                tvpValue = new TVP(tvpName);
            } else if (value instanceof SQLServerDataTable) {
                tvpValue = new TVP(tvpName, (SQLServerDataTable) value);
            } else if (value instanceof ResultSet) {
                tvpValue = new TVP(tvpName, (ResultSet) value);
            } else if (value instanceof ISQLServerDataRecord) {
                tvpValue = new TVP(tvpName, (ISQLServerDataRecord) value);
            } else {
                MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_TVPInvalidValue"));
                Object[] msgArgs = {parameterIndex};
                throw new SQLServerException(form.format(msgArgs), null);
            }

            if (!tvpValue.isNull() && (0 == tvpValue.getTVPColumnCount())) {
                throw new SQLServerException(SQLServerException.getErrString("R_TVPEmptyMetadata"), null);
            }
            name = (tvpValue).getTVPName();
            schemaName = tvpValue.getOwningSchemaNameTVP();

            value = tvpValue;
        }

        // setting JDBCType and exact length needed for AE stored procedure
        if (shouldHonorAEForParameter) {
            setForceEncryption(forceEncrypt);

            // set it if it is not output parameter or jdbcTypeSetByUser is null
            if (!(this.isOutput() && this.jdbcTypeSetByUser != null)) {
                setJdbcTypeSetByUser(jdbcType);
            }

            // skip it if is (character types or binary type) & is output parameter && value is already set,
            if ((!(jdbcType.isTextual() || jdbcType.isBinary())) || !(this.isOutput()) || (this.valueLength == 0)) {
                this.valueLength = Util.getValueLengthBaseOnJavaType(value, javaType, precision, scale, jdbcType);
                if (null != value && JavaType.STRING == javaType && (JDBCType.CHAR == jdbcType
                        || JDBCType.VARCHAR == jdbcType || JDBCType.LONGVARCHAR == jdbcType)) {
                    // AE parameter declarations must use encoded byte counts even when SSPAU re-tags the DTV.
                    this.valueLength = ((String) value).getBytes(con.getDatabaseCollation().getCharset()).length;
                }
            }

            if (null != scale) {
                this.outScale = scale;
            }
        }

        // Enforce defineParameterType type-family contract at setter time.
        // If defineParameterType() declared a character or binary family, the setter's JDBC type
        // must be in the same family. This catches mismatches early (e.g. setBytes after declaring VARCHAR)
        // and prevents the defineParameterTypeLengthHint from being misapplied to an incompatible type.
        // Check is done before SSPAU remapping since VARCHAR→NVARCHAR stays in the character family.
        if (defineParameterTypeSqlType != 0) {
            validateSetterTypeFamily(jdbcType, con);
        }

        // sendStringParametersAsUnicode
        // If set to true, this connection property tells the driver to send textual parameters
        // to the server as Unicode rather than MBCS. This is accomplished here by re-tagging
        // the value with the appropriate corresponding Unicode type.
        // JavaType.OBJECT == javaType when calling setNull()
        // Direct SQL also uses Unicode types internally to preserve text instead of encoded bytes.
        // Literal formatting still uses the connection's Unicode setting to choose the N prefix, unless the setter
        // requested a national character type. The setter's type is recorded before the re-tagging below.
        JDBCType rpcJdbcType = jdbcType;
        directSqlSetterType = isDirectSqlExecution ? jdbcType : null;
        if ((con.sendStringParametersAsUnicode() || isDirectSqlExecution) && (JavaType.STRING == javaType
                || JavaType.READER == javaType || JavaType.CLOB == javaType || JavaType.OBJECT == javaType)) {
            jdbcType = getSSPAUJDBCType(jdbcType);
            if (con.sendStringParametersAsUnicode()) {
                rpcJdbcType = jdbcType;
            }
        }

        DTV newDTV = new DTV();
        newDTV.setValue(con.getDatabaseCollation(), jdbcType, value, javaType, streamSetterArgs, calendar, scale, con,
                forceEncrypt);

        if (!con.sendStringParametersAsUnicode()) {
            newDTV.sendStringParametersAsUnicode = false;
        }

        inputDTV = setterDTV = newDTV;
        if (null != lengthHistory) {
            // Keep the RPC family across literal-only retagging and repeated LONG promotion during resolution.
            lengthHistoryJdbcType = rpcJdbcType;
        }
    }

    boolean isNull() {
        if (null != getterDTV)
            return getterDTV.isNull();

        return false;
    }

    boolean isValueGotten() {
        return null != getterDTV;

    }

    Object getValue(JDBCType jdbcType, InputStreamGetterArgs getterArgs, Calendar cal, TDSReader tdsReader,
            SQLServerStatement statement) throws SQLServerException {
        if (null == getterDTV)
            getterDTV = new DTV();

        deriveTypeInfo(tdsReader);
        // If the parameter is not encrypted or column encryption is turned off (either at connection or
        // statement level), cryptoMeta would be null.
        Object value = getterDTV.getValue(jdbcType, outScale, getterArgs, cal, typeInfo, cryptoMeta, tdsReader, statement);
        return value;
    }

    Object getSetterValue() {
        return setterDTV.getSetterValue();
    }

    boolean hasSetterDTV() {
        return null != setterDTV;
    }

    int getInt(TDSReader tdsReader, SQLServerStatement statement) throws SQLServerException {
        Integer value = (Integer) getValue(JDBCType.INTEGER, null, null, tdsReader, statement);
        return null != value ? value : 0;
    }

    /**
     * DTV execute op to determine the parameter type definition.
     */
    final class GetTypeDefinitionOp extends DTVExecuteOp {
        private static final String NVARCHAR_MAX = "nvarchar(max)";
        private static final String NVARCHAR_4K = "nvarchar(4000)";
        private static final String NTEXT = "ntext";

        private static final String VARCHAR_MAX = "varchar(max)";
        private static final String VARCHAR_8K = "varchar(8000)";
        private static final String TEXT = "text";

        private static final String VARBINARY_MAX = "varbinary(max)";
        private static final String VARBINARY_8K = "varbinary(8000)";
        private static final String IMAGE = "image";

        private final Parameter param;
        private final SQLServerConnection con;
        private final JDBCType inputJdbcType;

        GetTypeDefinitionOp(Parameter param, SQLServerConnection con) {
            this.param = param;
            this.con = con;
            inputJdbcType = param.lengthHistoryJdbcType;
        }

        private Integer getApplicationSpecifiedLengthHint(DTV dtv) throws SQLServerException {
            // Two independent sources can supply a length for short character/binary families:
            //
            // 1) defineParameterType(maxLength) - an explicit declaration. It is ENFORCED: a value
            //    longer than the declared length is an error, because the application has asserted
            //    a contract that it is violating.
            // 2) setObject(..., scaleOrLength) - an advisory HINT. It is never enforced. If the
            //    value does not fit, the declared length is silently widened to the actual value
            //    length so that nothing is truncated and nothing fails. This preserves the
            //    pre-existing behavior of setObject(), where scaleOrLength was ignored for
            //    character and binary types.
            boolean declaredViaDefineParameterType = param.defineParameterTypeSqlType != 0;

            // Assigned in separate branches rather than with a conditional expression on purpose:
            // defineParameterTypeLengthHint is a primitive int, so mixing it with the Integer
            // returned by getScale() in a ternary would force the whole expression to int and
            // auto-unbox a null scale into a NullPointerException.
            Integer lengthHint;
            if (declaredViaDefineParameterType) {
                lengthHint = param.defineParameterTypeLengthHint;
            } else {
                lengthHint = dtv.getScale();
            }

            if (null == lengthHint) {
                return null;
            }

            switch (dtv.getJdbcType()) {
                case CHAR:
                case VARCHAR:
                case NCHAR:
                case NVARCHAR:
                case BINARY:
                case VARBINARY:
                    break;
                default:
                    return null;
            }

            if (declaredViaDefineParameterType) {
                // A non-positive maxLength is rejected eagerly by
                // SQLServerPreparedStatement.defineParameterType() before the hint is ever stored,
                // so lengthHint is always positive on this path and needs no re-validation here.
                validateApplicationSpecifiedLength(dtv, lengthHint);
                return lengthHint;
            }

            return resolveSetObjectLengthHint(dtv, lengthHint);
        }

        /**
         * Resolves the effective declared length for a setObject(..., scaleOrLength) hint.
         *
         * The hint is advisory only. A non-positive length is not a usable declaration, so it is
         * ignored entirely and the driver falls back to its default sizing. A positive length is
         * honored when the value fits and widened to the actual value length when it does not, so
         * an undersized hint never truncates and never fails.
         *
         * @return the length to declare, or null to use the driver's default type definition
         */
        private Integer resolveSetObjectLengthHint(DTV dtv, int lengthHint) throws SQLServerException {
            if (lengthHint <= 0) {
                // Not a usable hint. Eligible inputs can still use the connection default.
                return null;
            }

            if (null == dtv.getSetterValue()) {
                // Nothing to measure against, so there is nothing to widen. The hint still shapes
                // the type definition of a null value.
                return lengthHint;
            }

            Integer actualLength = getActualValueLength(dtv);
            if (null == actualLength) {
                // The value is not a String or byte[], or the collation needed to measure it is
                // unavailable. Honoring the hint here could truncate, so fall back to the
                // driver's default sizing - which is what setObject() did before length hints.
                return null;
            }

            if (actualLength <= lengthHint) {
                return lengthHint;
            }

            if (logger.isLoggable(Level.FINER)) {
                logger.finer(param + " setObject length hint " + lengthHint + " is smaller than the actual value length "
                        + actualLength + " for JDBC type " + dtv.getJdbcType()
                        + "; widening the declared parameter length to " + actualLength
                        + ". The statement will be re-prepared if the type definition changed.");
            }

            return actualLength;
        }

        /**
         * Returns the length of the current setter value in the units the server uses for the
         * target type, or null if it cannot be determined.
         *
         * VARCHAR and CHAR lengths are byte counts on the server, so the value is measured using
         * the database collation's charset rather than the Java character count. Note that these
         * JDBC types only reach this point when sendStringParametersAsUnicode=false, because
         * {@link Parameter#setValue} re-tags character parameters as NVARCHAR otherwise - so the
         * measurement unit always matches the type that is actually declared on the wire.
         * NVARCHAR, NCHAR, BINARY and VARBINARY are already measured in the correct units by
         * {@link Util#getValueLengthBaseOnJavaType}.
         */
        private Integer getActualValueLength(DTV dtv) throws SQLServerException {
            return getActualValueLength(dtv, dtv.getJdbcType());
        }

        private Integer getActualValueLength(DTV dtv, JDBCType jdbcType) throws SQLServerException {
            Object setterValue = dtv.getSetterValue();
            if (null == setterValue) {
                return null;
            }

            JavaType javaType = dtv.getJavaType();
            if (JavaType.STRING != javaType && JavaType.BYTEARRAY != javaType) {
                return null;
            }

            if (JavaType.STRING == javaType && (JDBCType.CHAR == jdbcType || JDBCType.VARCHAR == jdbcType)) {
                SQLCollation collation = con.getDatabaseCollation();
                if (null == collation) {
                    return null;
                }
                Charset charset = collation.getCharset();
                return (null == charset) ? null : ((String) setterValue).getBytes(charset).length;
            }

            return Util.getValueLengthBaseOnJavaType(setterValue, javaType, null, dtv.getScale(), jdbcType);
        }

        private Integer getConnectionDefaultLength(DTV dtv) throws SQLServerException {
            // AE-enabled statements retain their original workflow, even for metadata-confirmed plaintext inputs.
            // Literal-only declaration passes must not observe values before RPC types have been restored.
            if (param.shouldHonorAEForParameter || null == param.lengthHistory || null != param.directSqlSetterType
                    || param.isOutput()
                    || 0 != param.defineParameterTypeSqlType || (null != dtv.getScale() && dtv.getScale() > 0)) {
                return null;
            }

            Integer actualLength = null == dtv.getSetterValue() ? Integer.valueOf(0)
                                                                : getActualValueLength(dtv, inputJdbcType);
            if (null == actualLength) {
                return null;
            }
            int floor = con.getStringParameterDefaultLength(inputJdbcType);
            return 0 == floor ? null
                              : Integer.valueOf(param.lengthHistory.resolveLength(inputJdbcType, floor, actualLength));
        }

        private Integer getBoundedDeclaredLengthHint(JDBCType jdbcType, int hintLength) {
            switch (jdbcType) {
                case CHAR:
                case VARCHAR:
                    return (hintLength > DataTypes.SHORT_VARTYPE_MAX_BYTES) ? null : hintLength;
                case NCHAR:
                case NVARCHAR:
                    return (hintLength > DataTypes.SHORT_VARTYPE_MAX_CHARS) ? null : hintLength;
                case BINARY:
                case VARBINARY:
                    return (hintLength > DataTypes.SHORT_VARTYPE_MAX_BYTES) ? null : hintLength;
                default:
                    return null;
            }
        }

        private void validateApplicationSpecifiedLength(DTV dtv, int applicationLengthHint)
                throws SQLServerException {
            if (null == dtv.getSetterValue()) {
                return;
            }

            Integer boundedDeclaredLength = getBoundedDeclaredLengthHint(dtv.getJdbcType(), applicationLengthHint);
            if (null == boundedDeclaredLength) {
                return;
            }

            JavaType javaType = dtv.getJavaType();
            if (JavaType.STRING != javaType && JavaType.BYTEARRAY != javaType) {
                return;
            }

            // Measured in the same units the server uses for the target type: bytes for
            // varchar/char, characters for nvarchar/nchar, bytes for binary/varbinary.
            Integer actualLength = getActualValueLength(dtv);
            if (null == actualLength) {
                return;
            }

            if (actualLength > boundedDeclaredLength) {
                MessageFormat form = new MessageFormat(
                        SQLServerException.getErrString("R_parameterTypeValueLengthExceedsHint"));
                Object[] msgArgs = {boundedDeclaredLength, actualLength};
                SQLServerException.makeFromDriverError(con, param, form.format(msgArgs), null, false);
            }
        }

        private void setTypeDefinition(DTV dtv) throws SQLServerException {
            boolean aeActive = param.shouldHonorAEForParameter && (null != jdbcTypeSetByUser)
                    && !(null == param.getCryptoMetadata() && param.renewDefinition);

            // Explicit declarations and advisory hints precede the adaptive connection default.
            Integer applicationLengthHint = aeActive ? null : getApplicationSpecifiedLengthHint(dtv);
            if (null == applicationLengthHint) {
                applicationLengthHint = getConnectionDefaultLength(dtv);
            }

            switch (dtv.getJdbcType()) {
                case TINYINT:
                    param.typeDefinition = SSType.TINYINT.toString();
                    break;

                case SMALLINT:
                    param.typeDefinition = SSType.SMALLINT.toString();
                    break;

                case INTEGER:
                    param.typeDefinition = SSType.INTEGER.toString();
                    break;

                case BIGINT:
                    param.typeDefinition = SSType.BIGINT.toString();
                    break;

                case REAL:
                    // sp_describe_parameter_encryption must be queried as real for AE
                    if (param.shouldHonorAEForParameter && (null != jdbcTypeSetByUser)
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        /*
                         * This means AE is ON in the connection, and (1) this is either the first round to SQL Server
                         * to get encryption meta data, or (2) this is the second round of renewing meta data and
                         * parameter is encrypted In both of these cases we need to send specific type info, otherwise
                         * generic type info can be used as before.
                         */
                        param.typeDefinition = SSType.REAL.toString();
                    } else {
                        // use FLOAT if column is not encrypted
                        param.typeDefinition = SSType.FLOAT.toString();
                    }
                    break;

                case FLOAT:
                case DOUBLE:
                    param.typeDefinition = SSType.FLOAT.toString();
                    break;

                case DECIMAL:
                case NUMERIC:
                    // First, bound the scale by the maximum allowed by SQL Server
                    if (scale > SQLServerConnection.MAX_DECIMAL_PRECISION) {
                        scale = SQLServerConnection.MAX_DECIMAL_PRECISION;
                    }

                    // Next, prepare with the largest of:
                    // - the value's scale (initial value, as limited above)
                    // - the specified input scale (if any)
                    // - the registered output scale
                    Integer inScale = dtv.getScale();
                    if (null != inScale && scale < inScale)
                        scale = inScale;

                    if (param.isOutput() && scale < param.getOutScale())
                        scale = param.getOutScale();

                    if (param.shouldHonorAEForParameter && (null != jdbcTypeSetByUser)
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        /*
                         * This means AE is ON in the connection, and (1) this is either the first round to SQL Server
                         * to get encryption meta data, or (2) this is the second round of renewing meta data and
                         * parameter is encrypted In both of these cases we need to send specific type info, otherwise
                         * generic type info can be used as before.
                         */
                        if (0 == valueLength) {
                            // for prepared statement and callable statement, There are only two cases where valueLength
                            // is 0:
                            // 1. when the parameter is output parameter
                            // 2. for input parameter, the value is null
                            // so, here, if the decimal parameter is encrypted and it is null and it is not outparameter
                            // then we set precision as the default precision instead of max precision
                            if (!isOutput()) {
                                param.typeDefinition = SSType.DECIMAL.toString() + "("
                                        + SQLServerConnection.DEFAULT_DECIMAL_PRECISION + "," + scale + ")";
                            }
                        } else {
                            if (SQLServerConnection.DEFAULT_DECIMAL_PRECISION >= valueLength) {
                                param.typeDefinition = SSType.DECIMAL.toString() + "("
                                        + SQLServerConnection.DEFAULT_DECIMAL_PRECISION + "," + scale + ")";

                                if (SQLServerConnection.DEFAULT_DECIMAL_PRECISION < (valueLength + scale)) {
                                    param.typeDefinition = SSType.DECIMAL.toString() + "("
                                            + (SQLServerConnection.DEFAULT_DECIMAL_PRECISION + scale) + "," + scale
                                            + ")";
                                }
                            } else {
                                param.typeDefinition = SSType.DECIMAL.toString() + "("
                                        + SQLServerConnection.MAX_DECIMAL_PRECISION + "," + scale + ")";
                            }
                        }

                        if (isOutput()) {
                            param.typeDefinition = SSType.DECIMAL.toString() + "("
                                    + SQLServerConnection.MAX_DECIMAL_PRECISION + ", " + scale + ")";
                        }

                        if (userProvidesPrecision) {
                            param.typeDefinition = SSType.DECIMAL.toString() + "(" + valueLength + "," + scale + ")";
                        }
                    } else {
                        if (con.getCalcBigDecimalPrecision() && dtv.getJavaType() == JavaType.BIGDECIMAL
                                && null != dtv.getSetterValue()) {
                            String[] plainValueArray = ((BigDecimal) dtv.getSetterValue()).abs().toPlainString()
                                    .split("\\.");

                            // Precision is computed as opposed to using BigDecimal.precision(). This is because the
                            // BigDecimal method can lead to inaccurate results.
                            int calculatedPrecision;

                            // If the string array has two parts, e.g .the input was a decimal, check if the first
                            // part is a 0. For BigDecimals with leading zeroes, the leading zero does not count towards
                            // precision. For all other decimals, we include the integer portion as part of the precision
                            // When the string array has just one part, we only look at that part to compute precision.
                            if (plainValueArray.length == 2) {
                                if (plainValueArray[0].length() == 1 && (Integer.parseInt(plainValueArray[0]) == 0)) {
                                    calculatedPrecision = plainValueArray[1].length();
                                } else {
                                    calculatedPrecision = plainValueArray[0].length() + plainValueArray[1].length();
                                }
                            } else {
                                calculatedPrecision = plainValueArray[0].length();
                            }

                            param.typeDefinition = SSType.DECIMAL.toString() + "(" + calculatedPrecision + ","
                                    + (plainValueArray.length == 2 ? plainValueArray[1].length() : 0) + ")";
                        } else {
                            param.typeDefinition = SSType.DECIMAL.toString() + "("
                                    + SQLServerConnection.MAX_DECIMAL_PRECISION + "," + scale + ")";
                        }
                    }
                    break;

                case MONEY:
                    param.typeDefinition = SSType.MONEY.toString();
                    break;
                case SMALLMONEY:
                    param.typeDefinition = SSType.MONEY.toString();

                    if (param.shouldHonorAEForParameter
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        param.typeDefinition = SSType.SMALLMONEY.toString();
                    }

                    break;
                case BIT:
                case BOOLEAN:
                    param.typeDefinition = SSType.BIT.toString();
                    break;

                case LONGVARBINARY:
                case BLOB:
                    param.typeDefinition = VARBINARY_MAX;
                    break;

                case BINARY:
                case VARBINARY:
                    // To avoid the server side cost of re-preparing, once a "long" type, always a "long" type...
                    if (VARBINARY_MAX.equals(param.typeDefinition) || IMAGE.equals(param.typeDefinition))
                        break;
                    if (param.shouldHonorAEForParameter && (null != jdbcTypeSetByUser)
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        /*
                         * This means AE is ON in the connection, and (1) this is either the first round to SQL Server
                         * to get encryption meta data, or (2) this is the second round of renewing meta data and
                         * parameter is encrypted In both of these cases we need to send specific type info, otherwise
                         * generic type info can be used as before.
                         */
                        if (0 == valueLength) {
                            // Workaround for the issue when inserting empty string and null into encrypted columns
                            param.typeDefinition = "varbinary(1)";
                            valueLength++;
                        } else {
                            param.typeDefinition = "varbinary(" + valueLength + ")";
                        }

                        if (JDBCType.LONGVARBINARY == jdbcTypeSetByUser) {
                            param.typeDefinition = VARBINARY_MAX;
                        }
                    } else if (null != applicationLengthHint) {
                        // Explicit declaration, advisory hint, or adaptive connection default.
                        int hint = applicationLengthHint;
                        if (hint > DataTypes.SHORT_VARTYPE_MAX_BYTES) {
                            param.typeDefinition = VARBINARY_MAX;
                        } else {
                            param.typeDefinition = SSType.VARBINARY.toString() + "(" + hint + ")";
                        }
                    } else
                        param.typeDefinition = VARBINARY_8K;
                    break;

                case VECTOR:
                    // Delegate scale resolution and type definition building to VectorUtils.
                    // v1: VECTOR(n)           - only FLOAT32, dimension type is implicit
                    // v2: VECTOR(n, FLOAT32)  - explicit dimension type required
                    //     VECTOR(n, FLOAT16)
                    param.typeDefinition = VectorUtils.getTypeDefinition(
                            (Vector) dtv.getSetterValue(),
                            param.isOutput(), param.getOutScale(),
                            param.getValueLength(),
                            con.getNegotiatedVectorVersion());
                    break;

                case DATE:
                    // Bind DATE values to pre-Katmai servers as DATETIME (which has no DATE-only type).
                    param.typeDefinition = con.isKatmaiOrLater() ? SSType.DATE.toString() : SSType.DATETIME.toString();
                    break;

                case TIME:
                    if (param.shouldHonorAEForParameter
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {

                        /*
                         * This means AE is ON in the connection, and (1) this is either the first round to SQL Server
                         * to get encryption meta data, or (2) this is the second round of renewing meta data and
                         * parameter is encrypted In both of these cases we need to send specific type info, otherwise
                         * generic type info can be used as before.
                         */

                        if (userProvidesScale) {
                            param.typeDefinition = SSType.TIME.toString() + "(" + outScale + ")";
                        } else {
                            param.typeDefinition = SSType.TIME.toString() + "(" + valueLength + ")";
                        }
                    } else {
                        param.typeDefinition = con.getSendTimeAsDatetime() ? SSType.DATETIME.toString()
                                                                           : SSType.TIME.toString();
                    }
                    break;

                case TIMESTAMP:
                    // Bind TIMESTAMP values to pre-Katmai servers as DATETIME. Bind TIMESTAMP values to
                    // Katmai and later servers as DATETIME2 to take advantage of increased precision.
                    if (param.shouldHonorAEForParameter
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        /*
                         * This means AE is ON in the connection, and (1) this is either the first round to SQL Server
                         * to get encryption meta data, or (2) this is the second round of renewing meta data and
                         * parameter is encrypted In both of these cases we need to send specific type info, otherwise
                         * generic type info can be used as before.
                         */
                        if (userProvidesScale) {
                            param.typeDefinition = getDatetimeDataType(con, outScale);
                        } else {
                            param.typeDefinition = getDatetimeDataType(con, valueLength);
                        }
                    } else {
                        param.typeDefinition = getDatetimeDataType(con, null);
                    }
                    break;

                case DATETIME:
                    // send as Datetime by default
                    param.typeDefinition = getDatetimeDataType(con, null);

                    if (param.shouldHonorAEForParameter
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        param.typeDefinition = SSType.DATETIME.toString();
                    }

                    if (!param.shouldHonorAEForParameter) {
                        // if AE is off and it is output parameter of stored procedure, sent it as datetime2(3)
                        // otherwise it returns incorrect milliseconds.
                        if (param.isOutput()) {
                            param.typeDefinition = getDatetimeDataType(con, outScale);
                        }
                    } else {
                        // when AE is on, set it to Datetime by default,
                        // However, if column is not encrypted and it is output parameter of stored procedure,
                        // renew it to datetime2(3)
                        if (null == param.getCryptoMetadata() && param.renewDefinition) {
                            if (param.isOutput()) {
                                param.typeDefinition = getDatetimeDataType(con, outScale);
                            }
                            break;
                        }
                    }
                    break;

                case SMALLDATETIME:
                    param.typeDefinition = getDatetimeDataType(con, null);

                    if (param.shouldHonorAEForParameter
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        param.typeDefinition = SSType.SMALLDATETIME.toString();
                    }

                    break;

                case TIME_WITH_TIMEZONE:
                case TIMESTAMP_WITH_TIMEZONE:
                case DATETIMEOFFSET:
                    if (param.shouldHonorAEForParameter
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        /*
                         * This means AE is ON in the connection, and (1) this is either the first round to SQL Server
                         * to get encryption meta data, or (2) this is the second round of renewing meta data and
                         * parameter is encrypted In both of these cases we need to send specific type info, otherwise
                         * generic type info can be used as before.
                         */
                        if (userProvidesScale) {
                            param.typeDefinition = SSType.DATETIMEOFFSET.toString() + "(" + outScale + ")";
                        } else {
                            param.typeDefinition = SSType.DATETIMEOFFSET.toString() + "(" + valueLength + ")";
                        }
                    } else {
                        param.typeDefinition = SSType.DATETIMEOFFSET.toString();
                    }
                    break;

                case LONGVARCHAR:
                case CLOB:
                    param.typeDefinition = VARCHAR_MAX;
                    break;

                case CHAR:
                case VARCHAR:
                    // To avoid the server side cost of re-preparing, once a "long" type, always a "long" type...
                    if (VARCHAR_MAX.equals(param.typeDefinition) || TEXT.equals(param.typeDefinition))
                        break;

                    // Adding for case useColumnEncryption=true & sendStringParametersAsUnicode=false
                    if (param.shouldHonorAEForParameter && (null != jdbcTypeSetByUser)
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        /*
                         * This means AE is ON in the connection, and (1) this is either the first round to SQL Server
                         * to get encryption meta data, or (2) this is the second round of renewing meta data and
                         * parameter is encrypted In both of these cases we need to send specific type info, otherwise
                         * generic type info can be used as before.
                         */
                        if (0 == valueLength) {
                            // Workaround for the issue when inserting empty string and null into encrypted columns
                            param.typeDefinition = SSType.VARCHAR.toString() + "(1)";
                            valueLength++;
                        } else {
                            param.typeDefinition = SSType.VARCHAR.toString() + "(" + valueLength + ")";

                            if (DataTypes.SHORT_VARTYPE_MAX_BYTES <= valueLength) {
                                param.typeDefinition = VARCHAR_MAX;
                            }
                        }
                    } else if (null != applicationLengthHint) {
                        // Explicit declaration, advisory hint, or adaptive connection default.
                        int hint = applicationLengthHint;
                        if (hint > DataTypes.SHORT_VARTYPE_MAX_BYTES) {
                            param.typeDefinition = VARCHAR_MAX;
                        } else {
                            param.typeDefinition = SSType.VARCHAR.toString() + "(" + hint + ")";
                        }
                    } else
                        param.typeDefinition = VARCHAR_8K;
                    break;

                case LONGNVARCHAR:
                    if (param.shouldHonorAEForParameter
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        /*
                         * This means AE is ON in the connection, and (1) this is either the first round to SQL Server
                         * to get encryption meta data, or (2) this is the second round of renewing meta data and
                         * parameter is encrypted In both of these cases we need to send specific type info, otherwise
                         * generic type info can be used as before.
                         */
                        if ((null != jdbcTypeSetByUser)
                                && ((jdbcTypeSetByUser == JDBCType.VARCHAR) || (jdbcTypeSetByUser == JDBCType.CHAR)
                                        || (jdbcTypeSetByUser == JDBCType.LONGVARCHAR))) {
                            if (0 == valueLength) {
                                // Workaround for the issue when inserting empty string and null into encrypted columns
                                param.typeDefinition = SSType.VARCHAR.toString() + "(1)";
                                valueLength++;
                            } else if (DataTypes.SHORT_VARTYPE_MAX_BYTES < valueLength) {
                                param.typeDefinition = VARCHAR_MAX;
                            } else {
                                param.typeDefinition = SSType.VARCHAR.toString() + "(" + valueLength + ")";
                            }

                            if (jdbcTypeSetByUser == JDBCType.LONGVARCHAR) {
                                param.typeDefinition = VARCHAR_MAX;
                            }
                        } else if ((null != jdbcTypeSetByUser) && (jdbcTypeSetByUser == JDBCType.NVARCHAR
                                || jdbcTypeSetByUser == JDBCType.LONGNVARCHAR)) {
                            if (0 == valueLength) {
                                // Workaround for the issue when inserting empty string and null into encrypted columns
                                param.typeDefinition = SSType.NVARCHAR.toString() + "(1)";
                                valueLength++;
                            } else if (DataTypes.SHORT_VARTYPE_MAX_CHARS < valueLength) {
                                param.typeDefinition = NVARCHAR_MAX;
                            } else {
                                param.typeDefinition = SSType.NVARCHAR.toString() + "(" + valueLength + ")";
                            }

                            if (jdbcTypeSetByUser == JDBCType.LONGNVARCHAR) {
                                param.typeDefinition = NVARCHAR_MAX;
                            }
                        } else { // used if setNull() is called with java.sql.Types.NCHAR
                            if (0 == valueLength) {
                                // Workaround for the issue when inserting empty string and null into encrypted columns
                                param.typeDefinition = SSType.NVARCHAR.toString() + "(1)";
                                valueLength++;
                            } else {
                                param.typeDefinition = SSType.NVARCHAR.toString() + "(" + valueLength + ")";

                                if (DataTypes.SHORT_VARTYPE_MAX_BYTES <= valueLength) {
                                    param.typeDefinition = NVARCHAR_MAX;
                                }
                            }
                        }
                        break;
                    } else
                        param.typeDefinition = NVARCHAR_MAX;
                    break;

                case NCLOB:
                    // do not need to check if AE is enabled or not,
                    // because NCLOB does not work with it
                    param.typeDefinition = NVARCHAR_MAX;
                    break;

                case NCHAR:
                case NVARCHAR:
                    // To avoid the server side cost of re-preparing, once a "long" type, always a "long" type...
                    if (NVARCHAR_MAX.equals(param.typeDefinition) || NTEXT.equals(param.typeDefinition))
                        break;

                    if (param.shouldHonorAEForParameter
                            && !(null == param.getCryptoMetadata() && param.renewDefinition)) {
                        /*
                         * This means AE is ON in the connection, and (1) this is either the first round to SQL Server
                         * to get encryption meta data, or (2) this is the second round of renewing meta data and
                         * parameter is encrypted In both of these cases we need to send specific type info, otherwise
                         * generic type info can be used as before.
                         */
                        if ((null != jdbcTypeSetByUser)
                                && ((jdbcTypeSetByUser == JDBCType.VARCHAR) || (jdbcTypeSetByUser == JDBCType.CHAR)
                                        || (JDBCType.LONGVARCHAR == jdbcTypeSetByUser))) {
                            if (0 == valueLength) {
                                // Workaround for the issue when inserting empty string and null into encrypted columns
                                param.typeDefinition = SSType.VARCHAR.toString() + "(1)";
                                valueLength++;
                            } else {
                                param.typeDefinition = SSType.VARCHAR.toString() + "(" + valueLength + ")";

                                if (DataTypes.SHORT_VARTYPE_MAX_BYTES < valueLength) {
                                    param.typeDefinition = VARCHAR_MAX;
                                }
                            }

                            if (JDBCType.LONGVARCHAR == jdbcTypeSetByUser) {
                                param.typeDefinition = VARCHAR_MAX;
                            }
                        } else if ((null != jdbcTypeSetByUser)
                                && ((jdbcTypeSetByUser == JDBCType.NVARCHAR) || (jdbcTypeSetByUser == JDBCType.NCHAR)
                                        || (JDBCType.LONGNVARCHAR == jdbcTypeSetByUser))) {
                            if (0 == valueLength) {
                                // Workaround for the issue when inserting empty string and null into encrypted columns
                                param.typeDefinition = SSType.NVARCHAR.toString() + "(1)";
                                valueLength++;
                            } else {
                                param.typeDefinition = SSType.NVARCHAR.toString() + "(" + valueLength + ")";

                                if (DataTypes.SHORT_VARTYPE_MAX_BYTES <= valueLength) {
                                    param.typeDefinition = NVARCHAR_MAX;
                                }
                            }

                            if (JDBCType.LONGNVARCHAR == jdbcTypeSetByUser) {
                                param.typeDefinition = NVARCHAR_MAX;
                            }
                        } else { // used if setNull() is called with java.sql.Types.NCHAR
                            if (0 == valueLength) {
                                // Workaround for the issue when inserting empty string and null into encrypted columns
                                param.typeDefinition = SSType.NVARCHAR.toString() + "(1)";
                                valueLength++;
                            } else {
                                param.typeDefinition = SSType.NVARCHAR.toString() + "(" + valueLength + ")";

                                if (DataTypes.SHORT_VARTYPE_MAX_BYTES <= valueLength) {
                                    param.typeDefinition = NVARCHAR_MAX;
                                }
                            }
                        }
                        break;
                    } else if (null != applicationLengthHint) {
                        // Explicit declaration, advisory hint, or adaptive connection default.
                        int hint = applicationLengthHint;
                        if (hint > DataTypes.SHORT_VARTYPE_MAX_CHARS) {
                            param.typeDefinition = NVARCHAR_MAX;
                        } else {
                            param.typeDefinition = SSType.NVARCHAR.toString() + "(" + hint + ")";
                        }
                    } else
                        param.typeDefinition = NVARCHAR_4K;
                    break;
                case SQLXML:
                    param.typeDefinition = SSType.XML.toString();
                    break;
                case JSON:
                    param.typeDefinition = SSType.JSON.toString();
                    break;
                case TVP:
                    // definition should contain the TVP name and the keyword READONLY
                    String schema = param.schemaName;

                    if (null != schema) {
                        param.typeDefinition = "[" + schema + "].[" + param.name + "] READONLY";
                    } else {
                        param.typeDefinition = "[" + param.name + "] READONLY";
                    }

                    break;

                case GUID:
                    param.typeDefinition = SSType.GUID.toString();
                    break;

                case SQL_VARIANT:
                    param.typeDefinition = SSType.SQL_VARIANT.toString();
                    break;

                case GEOMETRY:
                    param.typeDefinition = SSType.GEOMETRY.toString();
                    break;

                case GEOGRAPHY:
                    param.typeDefinition = SSType.GEOGRAPHY.toString();
                    break;
                default:
                    assert false : "Unexpected JDBC type " + dtv.getJdbcType();
                    break;
            }
        }

        /**
         * Generates the SQL datatype to use for Java date-based values. This
         * setting can be controlled by setting the "datetimeParameterType" connection
         * string. It defaults to "datetime2" for SQL Server 2008+ and always
         * uses "datetime" for older SQL Server installations.
         */
        String getDatetimeDataType(SQLServerConnection con, Integer scale) {
            String datatype;

            if (con.isKatmaiOrLater()) {
                String paramType = con.getDatetimeParameterType();
                if (paramType.equalsIgnoreCase(DatetimeType.DATETIME2.toString())) {
                    datatype = SSType.DATETIME2.toString();
                    if (scale != null) {
                        datatype += "(" + scale + ")";
                    }
                    return datatype;
                } else if (paramType.equalsIgnoreCase(DatetimeType.DATETIMEOFFSET.toString())) {
                    datatype = SSType.DATETIMEOFFSET.toString();
                    if (scale != null) {
                        datatype += "(" + scale + ")";
                    }
                    return datatype;
                } else {
                    return SSType.DATETIME.toString();
                }
            }

            /*
             * For older versions of SQL server and if for some reason the datetimeParameterType
             * connection property cannot be determined, we fall back to the "datetime"
             * format.
             */
            return SSType.DATETIME.toString();
        }

        void execute(DTV dtv, String strValue) throws SQLServerException {
            if (null != strValue && strValue.length() > DataTypes.SHORT_VARTYPE_MAX_CHARS)
                dtv.setJdbcType(JDBCType.LONGNVARCHAR);

            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Clob clobValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Byte byteValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Integer intValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, java.sql.Time timeValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, java.sql.Date dateValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, java.sql.Timestamp timestampValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, java.util.Date utildateValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, java.util.Calendar calendarValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, LocalDate localDateValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, LocalTime localTimeValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, LocalDateTime localDateTimeValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, OffsetTime offsetTimeValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, OffsetDateTime offsetDateTimeValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, microsoft.sql.DateTimeOffset dtoValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Float floatValue) throws SQLServerException {
            scale = 4;
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Double doubleValue) throws SQLServerException {
            scale = 4;
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, BigDecimal bigDecimalValue) throws SQLServerException {
            if (null != bigDecimalValue) {
                scale = bigDecimalValue.scale();

                // BigDecimal in JRE 1.5 and later JVMs exposes an implementation detail
                // that allows representation of large values in small space by interpreting
                // a negative value for scale to imply scientific notation (e.g. 1 E 10^n)
                // would have a scale of -n. A BigDecimal value with a negative scale has
                // no fractional component.
                if (scale < 0)
                    scale = 0;
            }

            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Long longValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, java.math.BigInteger bigIntegerValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Short shortValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Boolean booleanValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, UUID uuidValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, byte[] byteArrayValue) throws SQLServerException {
            // exclude JDBC typecasting for Geometry/Geography as these datatypes don't have a size limit.
            if (null != byteArrayValue && byteArrayValue.length > DataTypes.SHORT_VARTYPE_MAX_BYTES
                    && (dtv.getJdbcType() != JDBCType.GEOMETRY && dtv.getJdbcType() != JDBCType.GEOGRAPHY))
                dtv.setJdbcType(dtv.getJdbcType().isBinary() ? JDBCType.LONGVARBINARY : JDBCType.LONGVARCHAR);

            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Blob blobValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, InputStream inputStreamValue) throws SQLServerException {
            StreamSetterArgs streamSetterArgs = dtv.getStreamSetterArgs();

            JDBCType jdbcType = dtv.getJdbcType();

            // If the JDBC type is currently a "short" type, then figure out if needs to be bumped up to a "long" type
            if (JDBCType.CHAR == jdbcType || JDBCType.VARCHAR == jdbcType || JDBCType.BINARY == jdbcType
                    || JDBCType.VARBINARY == jdbcType) {
                // If we know the length is too long for a "short" type, then convert to a "long" type.
                if (streamSetterArgs.getLength() > DataTypes.SHORT_VARTYPE_MAX_BYTES)
                    dtv.setJdbcType(jdbcType.isBinary() ? JDBCType.LONGVARBINARY : JDBCType.LONGVARCHAR);

                // If the length of the value is unknown, then figure out whether it is at least longer
                // than what will fit into a "short" type.
                else if (DataTypes.UNKNOWN_STREAM_LENGTH == streamSetterArgs.getLength()) {
                    byte[] vartypeBytes = new byte[1 + DataTypes.SHORT_VARTYPE_MAX_BYTES];
                    BufferedInputStream bufferedStream = new BufferedInputStream(inputStreamValue, vartypeBytes.length);

                    int bytesRead = 0;

                    try {
                        bufferedStream.mark(vartypeBytes.length);

                        bytesRead = bufferedStream.read(vartypeBytes, 0, vartypeBytes.length);

                        if (-1 == bytesRead)
                            bytesRead = 0;

                        bufferedStream.reset();
                    } catch (IOException e) {
                        MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_errorReadingStream"));
                        Object[] msgArgs = {e.toString()};
                        SQLServerException.makeFromDriverError(null, null, form.format(msgArgs), "", true, e);
                    }

                    dtv.setValue(bufferedStream, JavaType.INPUTSTREAM);

                    // If the stream is longer than what can fit into the "short" type, then use the "long" type
                    // instead.
                    // Otherwise, we know the exact stream length since we reached end of stream before reading
                    // SHORT_VARTYPE_MAX_BYTES + 1
                    // bytes. So adjust the setter args to reflect the known length to avoid unnecessarily copying the
                    // stream again in SendByRPCOp.
                    if (bytesRead > DataTypes.SHORT_VARTYPE_MAX_BYTES)
                        dtv.setJdbcType(jdbcType.isBinary() ? JDBCType.LONGVARBINARY : JDBCType.LONGVARCHAR);
                    else
                        streamSetterArgs.setLength(bytesRead);
                }
            }

            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Reader readerValue) throws SQLServerException {
            // If the JDBC type is currently a "short" type, then figure out if needs to be bumped up to a "long" type
            if (JDBCType.NCHAR == dtv.getJdbcType() || JDBCType.NVARCHAR == dtv.getJdbcType()) {
                StreamSetterArgs streamSetterArgs = dtv.getStreamSetterArgs();

                // If we know the length is too long for a "short" type, then convert to a "long" type.
                if (streamSetterArgs.getLength() > DataTypes.SHORT_VARTYPE_MAX_CHARS)
                    dtv.setJdbcType(JDBCType.LONGNVARCHAR);

                // If the length of the value is unknown, then figure out whether it is at least longer
                // than what will fit into a "short" type.
                else if (DataTypes.UNKNOWN_STREAM_LENGTH == streamSetterArgs.getLength()) {
                    char[] vartypeChars = new char[1 + DataTypes.SHORT_VARTYPE_MAX_CHARS];
                    BufferedReader bufferedReader = new BufferedReader(readerValue, vartypeChars.length);

                    int charsRead = 0;

                    try {
                        bufferedReader.mark(vartypeChars.length);

                        charsRead = bufferedReader.read(vartypeChars, 0, vartypeChars.length);

                        if (-1 == charsRead)
                            charsRead = 0;

                        bufferedReader.reset();
                    } catch (IOException e) {
                        MessageFormat form = new MessageFormat(SQLServerException.getErrString("R_errorReadingStream"));
                        Object[] msgArgs = {e.toString()};
                        SQLServerException.makeFromDriverError(null, null, form.format(msgArgs), "", true, e);
                    }

                    dtv.setValue(bufferedReader, JavaType.READER);

                    if (charsRead > DataTypes.SHORT_VARTYPE_MAX_CHARS)
                        dtv.setJdbcType(JDBCType.LONGNVARCHAR);
                    else
                        streamSetterArgs.setLength(charsRead);
                }
            }

            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, SQLServerSQLXML xmlValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, com.microsoft.sqlserver.jdbc.TVP tvpValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        void execute(DTV dtv, Vector vectorValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

        /*
         * (non-Javadoc)
         * @see com.microsoft.sqlserver.jdbc.DTVExecuteOp#execute(com.microsoft.sqlserver.jdbc.DTV,
         * microsoft.sql.SqlVariant)
         */
        @Override
        void execute(DTV dtv, SqlVariant sqlVariantValue) throws SQLServerException {
            setTypeDefinition(dtv);
        }

    }

    /**
     * Returns a string used to define the parameter type for the server; null if no value for the parameter has been
     * set or registered.
     */
    String getTypeDefinition(SQLServerConnection con, TDSReader tdsReader) throws SQLServerException {
        if (null == inputDTV)
            return null;

        inputDTV.executeOp(new GetTypeDefinitionOp(this, con));
        return typeDefinition;
    }

    void sendByRPC(TDSWriter tdsWriter, SQLServerStatement statement) throws SQLServerException {
        assert null != inputDTV : "Parameter was neither set nor registered";
        SQLServerConnection conn = statement.connection;

        try {
            inputDTV.sendCryptoMetaData(this.cryptoMeta, tdsWriter);
            inputDTV.setJdbcTypeSetByUser(getJdbcTypeSetByUser(), getValueLength());
            inputDTV.sendByRPC(name, null, conn.getDatabaseCollation(), valueLength, isOutput() ? outScale : scale,
                    isOutput(), tdsWriter, statement);
        } finally {
            // reset the cryptoMeta in IOBuffer
            inputDTV.sendCryptoMetaData(null, tdsWriter);
        }
        // Per JDBC spec:
        // "If in the execution of a PreparedStatement object, the JDBC driver reads values set
        // for the parameter markers by the methods setAsciiStream, setBinaryStream, setCharacterStream,
        // setNCharacterStream, or setUnicodeStream, those parameters must be reset prior to the next
        // execution of the PreparedStatement object otherwise a SQLException will be thrown."
        //
        // Clear the input and setter DTVs to relinquish their hold on the stream resource and ensure
        // that the next call to execute will throw a SQLException (from getTypeDefinitionOp).
        // Don't clear the registered output DTV so that the parameter will still be an OUT (IN/OUT) parameter.
        if (JavaType.INPUTSTREAM == inputDTV.getJavaType() || JavaType.READER == inputDTV.getJavaType()) {
            inputDTV = setterDTV = null;
        }
    }

    JDBCType getJdbcTypeSetByUser() {
        return jdbcTypeSetByUser;
    }

    void setJdbcTypeSetByUser(JDBCType jdbcTypeSetByUser) {
        this.jdbcTypeSetByUser = jdbcTypeSetByUser;
    }

    int getValueLength() {
        return valueLength;
    }

    void setValueLength(int valueLength) {
        this.valueLength = valueLength;
        userProvidesPrecision = true;
    }

    boolean getForceEncryption() {
        return forceEncryption;
    }

    void setForceEncryption(boolean forceEncryption) {
        this.forceEncryption = forceEncryption;
    }
}
