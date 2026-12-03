/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import java.math.BigDecimal;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;
import java.util.ServiceLoader;
import java.util.logging.Level;
import java.util.logging.Logger;


/** Validates only user telemetry options; never retains SQL credentials or initializes an SDK. */
final class UserOtelConfiguration {
    private UserOtelConfiguration() {}

    private static final Logger OTEL_LOGGER = Logger.getLogger("com.microsoft.sqlserver.jdbc.PerformanceMetrics.UserOtel");

    static Properties validate(Properties properties) throws SQLServerException {
        Properties options = new Properties();
        try {
            String endpoint = properties.getProperty(SQLServerDriverStringProperty.OTEL_ENDPOINT.toString());
            if (endpoint != null) {
                URI uri = new URI(endpoint.trim());
                if (!("https".equalsIgnoreCase(uri.getScheme()) || "http".equalsIgnoreCase(uri.getScheme()))
                        || uri.getHost() == null || uri.getRawUserInfo() != null || uri.getRawQuery() != null
                        || uri.getRawFragment() != null || uri.getPort() > 65535 || uri.getPort() == 0) {
                    throw new IllegalArgumentException();
                }
                options.setProperty(SQLServerDriverStringProperty.OTEL_ENDPOINT.toString(),
                        uri.normalize().toASCIIString());
            }
            String levelName = SQLServerDriverIntProperty.OTEL_LOG_LEVEL.toString();
            int level = Integer.parseInt(properties.getProperty(levelName, "0").trim());
            if (!SQLServerDriverIntProperty.OTEL_LOG_LEVEL.isValidValue(level)) {
                throw new IllegalArgumentException();
            }
            options.setProperty(levelName, Integer.toString(level));
            String callbackName = SQLServerDriverStringProperty.OTEL_ACCESS_TOKEN_CALLBACK.toString();
            String callback = properties.getProperty(callbackName);
            if (callback != null) {
                callback = callback.trim();
                if (!callback.matches(
                        "[\\p{javaJavaIdentifierStart}][\\p{javaJavaIdentifierPart}]*(\\.[\\p{javaJavaIdentifierStart}][\\p{javaJavaIdentifierPart}]*)*")) {
                    throw new IllegalArgumentException();
                }
                options.setProperty(callbackName, callback);
            }
            threshold(properties, options, SQLServerDriverStringProperty.OTEL_CONNECTION_SPAN_DURATION_THRESHOLD);
            threshold(properties, options, SQLServerDriverStringProperty.OTEL_STATEMENT_SPAN_DURATION_THRESHOLD);
            attributeFilters(properties, options);
            String failName = SQLServerDriverBooleanProperty.OTEL_TELEMETRY_FAIL_ON_ERROR.toString();
            String failText = properties.getProperty(failName, Boolean.toString(
                    SQLServerDriverBooleanProperty.OTEL_TELEMETRY_FAIL_ON_ERROR.getDefaultValue())).trim();
            if (!"true".equalsIgnoreCase(failText) && !"false".equalsIgnoreCase(failText)) {
                throw new IllegalArgumentException();
            }
            options.setProperty(failName, Boolean.toString(Boolean.parseBoolean(failText)));
        } catch (IllegalArgumentException | ArithmeticException | URISyntaxException e) {
            // Neither the value nor the cause is safe to include in diagnostics.
            SQLServerException.makeFromDriverError(null, null,
                    SQLServerException.getErrString("R_invalidUserOtelConfiguration"), null, false);
        }
        return options;
    }

    private static void threshold(Properties properties, Properties options, SQLServerDriverStringProperty property) {
        String value = properties.getProperty(property.toString());
        if (value != null) {
            BigDecimal seconds = new BigDecimal(value.trim());
            if (seconds.signum() < 0
                    || seconds.scaleByPowerOfTen(9).compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) > 0) {
                throw new IllegalArgumentException();
            }
            options.setProperty(property.toString(), seconds.stripTrailingZeros().toString());
        }
    }

    private static void attributeFilters(Properties properties, Properties options) {
        String raw = properties.getProperty(SQLServerDriverStringProperty.OTEL_SPAN_ATTRIBUTE_FILTERS.toString());
        if (raw == null) {
            return;
        }
        String value = raw.trim();
        if (value.startsWith("{") && value.endsWith("}")) {
            value = value.substring(1, value.length() - 1).trim();
        } else if (value.contains("{") || value.contains("}")) {
            throw new IllegalArgumentException();
        }
        if (value.isEmpty()) {
            throw new IllegalArgumentException();
        }

        Set<String> numeric = numericFilterAttributes();
        Set<String> strings = stringFilterAttributes();
        Set<String> booleans = booleanFilterAttributes();
        Set<String> seen = new HashSet<>();
        StringBuilder canonical = new StringBuilder("{");
        String[] entries = value.split(",", -1);
        for (int i = 0; i < entries.length; i++) {
            String entry = entries[i].trim();
            FilterExpression expression = FilterExpression.parse(entry);
            if (!seen.add(expression.key)) {
                throw new IllegalArgumentException();
            }
            if (numeric.contains(expression.key)) {
                BigDecimal number = new BigDecimal(expression.value);
                if (number.signum() < 0) {
                    throw new IllegalArgumentException();
                }
                if ("mssql.span.duration".equals(expression.key)
                        && number.scaleByPowerOfTen(9).compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) > 0) {
                    throw new IllegalArgumentException();
                }
                expression.value = number.stripTrailingZeros().toString();
            } else if (booleans.contains(expression.key)) {
                if (!expression.operator.isEqualityOnly()
                        || (!"true".equalsIgnoreCase(expression.value) && !"false".equalsIgnoreCase(expression.value))) {
                    throw new IllegalArgumentException();
                }
                expression.value = expression.value.toLowerCase(java.util.Locale.US);
            } else if (strings.contains(expression.key)) {
                if (!expression.operator.isEqualityOnly() || expression.value.isEmpty()) {
                    throw new IllegalArgumentException();
                }
            } else {
                throw new IllegalArgumentException();
            }
            if (i > 0) {
                canonical.append(',');
            }
            canonical.append(expression.key).append(expression.operator.text).append(expression.value);
        }
        canonical.append('}');
        options.setProperty(SQLServerDriverStringProperty.OTEL_SPAN_ATTRIBUTE_FILTERS.toString(), canonical.toString());
    }

    static PerformanceLog.Registration create(Properties properties) throws SQLServerException {
        // Only explicit true opts into failing SQL setup. Invalid policy values fail open as well.
        boolean failOnError = properties != null && "true".equalsIgnoreCase(
                properties.getProperty("otelTelemetryFailOnError", "false").trim());
        try {
            if (!isConfigured(properties)) {
                return null;
            }
            Properties options = validate(properties);
            if (!options.containsKey(SQLServerDriverStringProperty.OTEL_ENDPOINT.toString())) {
                return null;
            }
            for (UserOtelTelemetryProvider provider : ServiceLoader.load(UserOtelTelemetryProvider.class)) {
                PerformanceLogCallback callback = provider.create((Properties) options.clone());
                if (callback != null) {
                    return new PerformanceLog.Registration(callback, false);
                }
            }
            logTelemetryFailure("no usable provider", null);
            if (failOnError) {
                telemetryFailure();
            }
        } catch (Throwable failure) {
            if (failure instanceof VirtualMachineError) {
                throw (VirtualMachineError) failure;
            }
            if (failure instanceof ThreadDeath) {
                throw (ThreadDeath) failure;
            }
            logTelemetryFailure("configuration or provider initialization failed", failure);
            if (failOnError) {
                if (failure instanceof SQLServerException) {
                    throw (SQLServerException) failure;
                }
                telemetryFailure();
            }
        }
        return null;
    }

    private static void telemetryFailure() throws SQLServerException {
        SQLServerException.makeFromDriverError(null, null,
                SQLServerException.getErrString("R_otelTelemetryFailOnError"), null, false);
    }

    private static void logTelemetryFailure(String stage, Throwable failure) {
        try {
            if (OTEL_LOGGER.isLoggable(Level.SEVERE)) {
                // Never attach an exception, its message, or configuration to a LogRecord.
                OTEL_LOGGER.log(Level.SEVERE, "OpenTelemetry unavailable: " + stage);
            }
        } catch (Throwable loggingFailure) {
            if (loggingFailure instanceof VirtualMachineError) {
                throw (VirtualMachineError) loggingFailure;
            }
            if (loggingFailure instanceof ThreadDeath) {
                throw (ThreadDeath) loggingFailure;
            }
            // A user logging handler must not break SQL while reporting an instrumentation failure.
        }
    }

    private static boolean isConfigured(Properties properties) {
        return properties != null && (properties.getProperty("otelEndpoint") != null
                || properties.getProperty("otelAccessTokenCallback") != null
                || properties.getProperty("otelLogLevel") != null
                || properties.getProperty("otelConnectionSpanDurationThreshold") != null
                || properties.getProperty("otelStatementSpanDurationThreshold") != null
                || properties.getProperty("otelSpanAttributeFilters") != null
                || properties.getProperty("otelTelemetryFailOnError") != null);
    }

    private static Set<String> numericFilterAttributes() {
        Set<String> attributes = new HashSet<>();
        attributes.add("mssql.span.duration");
        attributes.add("mssql.connection.attempt");
        attributes.add("mssql.connection.attempt_count");
        attributes.add("mssql.connection.retry_count");
        attributes.add("mssql.connection.redirect_count");
        attributes.add("mssql.connection.login_timeout");
        attributes.add("mssql.connection.socket_timeout");
        attributes.add("mssql.connection.connect_retry_count");
        attributes.add("mssql.connection.connect_retry_interval");
        attributes.add("mssql.statement.attempt");
        attributes.add("mssql.statement.attempt_count");
        attributes.add("mssql.statement.retry_count");
        attributes.add("mssql.statement.parameter_count");
        attributes.add("mssql.statement.batch_size");
        attributes.add("mssql.statement.query_timeout");
        attributes.add("mssql.statement.update_count");
        return attributes;
    }

    private static Set<String> booleanFilterAttributes() {
        Set<String> attributes = new HashSet<>();
        attributes.add("mssql.connection.trust_server_certificate");
        attributes.add("mssql.connection.multi_subnet_failover");
        attributes.add("mssql.connection.transparent_network_ip_resolution");
        attributes.add("mssql.connection.budget_exhausted");
        return attributes;
    }

    private static Set<String> stringFilterAttributes() {
        Set<String> attributes = new HashSet<>();
        attributes.add("mssql.connection.application_intent");
        attributes.add("mssql.connection.attempt_reason");
        attributes.add("mssql.connection.attempt_outcome");
        attributes.add("mssql.connection.outcome");
        attributes.add("mssql.connection.failure_phase");
        attributes.add("mssql.connection.redirect.type");
        attributes.add("mssql.statement.type");
        attributes.add("mssql.statement.api");
        attributes.add("mssql.statement.operation");
        attributes.add("mssql.statement.result_kind");
        attributes.add("mssql.statement.attempt_reason");
        attributes.add("mssql.statement.attempt_outcome");
        attributes.add("mssql.statement.outcome");
        attributes.add("mssql.statement.failure_phase");
        attributes.add("mssql.statement.response_buffering");
        attributes.add("mssql.statement.protocol");
        attributes.add("mssql.statement.protocol_operation");
        return attributes;
    }

    private static final class FilterExpression {
        enum Operator {
            EQUAL("=", true), NOT_EQUAL("!=", true), GREATER_THAN(">", false),
            GREATER_EQUAL(">=", false), LESS_THAN("<", false), LESS_EQUAL("<=", false);

            final String text;
            final boolean equality;

            Operator(String text, boolean equality) {
                this.text = text;
                this.equality = equality;
            }

            boolean isEqualityOnly() {
                return equality;
            }
        }

        final String key;
        final Operator operator;
        String value;

        private FilterExpression(String key, Operator operator, String value) {
            this.key = key;
            this.operator = operator;
            this.value = value;
        }

        static FilterExpression parse(String entry) {
            Operator[] operators = {Operator.GREATER_EQUAL, Operator.LESS_EQUAL, Operator.NOT_EQUAL,
                    Operator.GREATER_THAN, Operator.LESS_THAN, Operator.EQUAL};
            for (Operator operator : operators) {
                int position = entry.indexOf(operator.text);
                if (position > 0) {
                    String key = entry.substring(0, position).trim();
                    String value = entry.substring(position + operator.text.length()).trim();
                    if (key.isEmpty() || value.isEmpty()) {
                        throw new IllegalArgumentException();
                    }
                    return new FilterExpression(key, operator, value);
                }
            }
            throw new IllegalArgumentException();
        }
    }
}
