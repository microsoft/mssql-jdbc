/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import java.text.MessageFormat;
import java.util.List;


/**
 * Validates the parameter encryption metadata returned by sp_describe_parameter_encryption, and enforces Force
 * Encryption on parameters before their values are sent.
 * <p>
 * The server decides which parameters are encrypted. A parameter that the application set with forceEncrypt=true must
 * never be sent in plaintext, whatever rows the server returns. Each parameter must therefore receive exactly one row,
 * and a forced parameter that has no encryption metadata must be rejected before its value is written.
 */
final class ParameterEncryptionMetadataValidator {

    private ParameterEncryptionMetadataValidator() {
        throw new UnsupportedOperationException(SQLServerException.getErrString("R_notSupported"));
    }

    /**
     * Returns the index of the parameter named in a row of the second result set of sp_describe_parameter_encryption,
     * and records that the parameter received its row.
     *
     * @param paramName
     *        the parameter name in the row
     * @param parameterNames
     *        the names of the statement parameters
     * @param received
     *        one flag per parameter, set when its row has been read
     * @param userSql
     *        the statement text, for the error message
     * @return the zero-based parameter index
     * @throws SQLServerException
     *         if the row names an unknown parameter, or a parameter that already received a row
     */
    static int recordDescribedParameter(String paramName, List<String> parameterNames, boolean[] received,
            String userSql) throws SQLServerException {
        int paramIndex = (null == paramName || null == parameterNames) ? -1 : parameterNames.indexOf(paramName);
        if (paramIndex < 0 || paramIndex >= received.length) {
            MessageFormat form = new MessageFormat(
                    SQLServerException.getErrString("R_UnknownParamEncryptionMetadata"));
            throw new SQLServerException(form.format(new Object[] {paramName, userSql}), null, 0, null);
        }
        if (received[paramIndex]) {
            MessageFormat form = new MessageFormat(
                    SQLServerException.getErrString("R_DuplicateParamEncryptionMetadata"));
            throw new SQLServerException(form.format(new Object[] {paramName, userSql}), null, 0, null);
        }
        received[paramIndex] = true;
        return paramIndex;
    }

    /**
     * Checks that every parameter received a row from sp_describe_parameter_encryption.
     *
     * @param received
     *        one flag per parameter, set when its row has been read
     * @param userSql
     *        the statement text, for the error message
     * @throws SQLServerException
     *         if any parameter did not receive a row
     */
    static void checkAllParametersDescribed(boolean[] received, String userSql) throws SQLServerException {
        for (boolean r : received) {
            if (!r) {
                MessageFormat form = new MessageFormat(
                        SQLServerException.getErrString("R_MissingParamEncryptionMetadata"));
                throw new SQLServerException(form.format(new Object[] {userSql}), null, 0, null);
            }
        }
    }

    /**
     * Returns the zero-based index of the first parameter that has Force Encryption set but no encryption metadata, or
     * -1 if there is none.
     *
     * @param params
     *        the parameters, may be null
     * @return the index of the first forced parameter without encryption metadata, or -1
     */
    static int findUnencryptedForcedParameter(Parameter[] params) {
        if (null != params) {
            for (int i = 0; i < params.length; i++) {
                Parameter param = params[i];
                if (null != param && param.getForceEncryption() && null == param.cryptoMeta) {
                    return i;
                }
            }
        }
        return -1;
    }

    /**
     * Throws if a parameter that has Force Encryption set has no encryption metadata, so its value would be sent in
     * plaintext.
     *
     * @param params
     *        the parameters, may be null
     * @param userSql
     *        the statement text, for the error message
     * @throws SQLServerException
     *         if a forced parameter has no encryption metadata
     */
    static void checkForcedParametersEncrypted(Parameter[] params, String userSql) throws SQLServerException {
        int index = findUnencryptedForcedParameter(params);
        if (index >= 0) {
            throwForcedParameterNotEncrypted(userSql, index);
        }
    }

    /**
     * Returns whether any parameter of any batch entry has Force Encryption set.
     *
     * @param batchParamValues
     *        the batch entries, may be null
     * @return true if a parameter has Force Encryption set
     */
    static boolean hasForcedParameter(List<Parameter[]> batchParamValues) {
        if (null != batchParamValues) {
            for (Parameter[] entry : batchParamValues) {
                for (Parameter param : entry) {
                    if (null != param && param.getForceEncryption()) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Throws the Force Encryption error for a parameter that the server reports as plaintext.
     *
     * @param userSql
     *        the statement text
     * @param paramIndex
     *        the zero-based parameter index
     * @throws SQLServerException
     *         always
     */
    static void throwForcedParameterNotEncrypted(String userSql, int paramIndex) throws SQLServerException {
        MessageFormat form = new MessageFormat(
                SQLServerException.getErrString("R_ForceEncryptionTrue_HonorAETrue_UnencryptedColumn"));
        throw new SQLServerException(form.format(new Object[] {userSql, paramIndex + 1}), null, 0, null);
    }
}
