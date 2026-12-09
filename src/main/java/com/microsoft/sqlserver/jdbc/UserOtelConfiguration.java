/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Properties;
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
            String intervalName = SQLServerDriverIntProperty.OTEL_METRIC_EXPORT_INTERVAL_SECONDS.toString();
            int interval = Integer.parseInt(properties.getProperty(intervalName, "60").trim());
            if (!SQLServerDriverIntProperty.OTEL_METRIC_EXPORT_INTERVAL_SECONDS.isValidValue(interval)) {
                throw new IllegalArgumentException();
            }
            options.setProperty(intervalName, Integer.toString(interval));
            String filtersName = SQLServerDriverStringProperty.OTEL_SPAN_ATTRIBUTE_FILTERS.toString();
            String filters = UserOtelSpanAttributeFilters.parse(properties.getProperty(filtersName)).canonical();
            if (filters != null) {
                options.setProperty(filtersName, filters);
            }
            String failName = SQLServerDriverBooleanProperty.OTEL_TELEMETRY_FAIL_ON_ERROR.toString();
            String failText = properties.getProperty(failName, Boolean.toString(
                    SQLServerDriverBooleanProperty.OTEL_TELEMETRY_FAIL_ON_ERROR.getDefaultValue())).trim();
            if (!"true".equalsIgnoreCase(failText) && !"false".equalsIgnoreCase(failText)) {
                throw new IllegalArgumentException();
            }
            options.setProperty(failName, Boolean.toString(Boolean.parseBoolean(failText)));
            String queueName = SQLServerDriverIntProperty.OTEL_QUEUE_CAPACITY.toString();
            int queueCapacity = Integer.parseInt(properties.getProperty(queueName,
                    Integer.toString(SQLServerDriverIntProperty.OTEL_QUEUE_CAPACITY.getDefaultValue())).trim());
            if (!SQLServerDriverIntProperty.OTEL_QUEUE_CAPACITY.isValidValue(queueCapacity)) {
                throw new IllegalArgumentException();
            }
            options.setProperty(queueName, Integer.toString(queueCapacity));
        } catch (IllegalArgumentException | ArithmeticException | URISyntaxException e) {
            // Neither the value nor the cause is safe to include in diagnostics.
            SQLServerException.makeFromDriverError(null, null,
                    SQLServerException.getErrString("R_invalidUserOtelConfiguration"), null, false);
        }
        return options;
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
                || properties.getProperty("otelMetricExportIntervalSeconds") != null
                || properties.getProperty("otelQueueCapacity") != null
                || properties.getProperty("otelSpanAttributeFilters") != null
                || properties.getProperty("otelTelemetryFailOnError") != null);
    }

}
