/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Properties;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import org.junit.jupiter.api.Test;

class UserOtelFailurePolicyTest {
    @Test
    void callbackAssertionFailureCannotReplaceSqlFailure() {
        PerformanceLogCallback callback = new PerformanceLogCallback() {
            @Override
            public void publish(PerformanceActivity activity, int connection, long duration, Exception exception) {
                throw new AssertionError("SECRET callback");
            }
            @Override
            public void publish(PerformanceActivity activity, int connection, int statement, long duration,
                    Exception exception) {
                throw new AssertionError("SECRET callback");
            }
            @Override
            public void publish(PerformanceLogEvent event) {
                throw new AssertionError("SECRET callback");
            }
        };
        PerformanceLog.registerCallback(callback);
        java.sql.SQLException sqlFailure = new java.sql.SQLException("SQL failure");
        try {
            java.sql.SQLException actual = assertThrows(java.sql.SQLException.class, () -> {
                try (PerformanceLog.Scope scope = PerformanceLog.createScope(
                        Logger.getLogger("test.otel.policy"), new SQLServerConnection("test"),
                        PerformanceActivity.CONNECTION)) {
                    throw sqlFailure;
                }
            });
            assertSame(sqlFailure, actual);
            assertEquals(0, actual.getSuppressed().length);
        } finally {
            PerformanceLog.unregisterCallback();
        }
    }

    @Test
    void malformedTelemetryDoesNotReplaceSqlConfigurationError() {
        for (String policy : new String[] {"", ";otelTelemetryFailOnError=false", ";otelTelemetryFailOnError=INVALID"}) {
            SQLServerException failure = assertThrows(SQLServerException.class,
                    () -> new SQLServerDriver().connect("jdbc:sqlserver://localhost;loginTimeout=INVALID;"
                            + "otelEndpoint=https://SECRET@example.com" + policy, new Properties()));
            assertTrue(failure.getMessage().contains("timeout"));
            assertFalse(failure.getMessage().contains("SECRET"));
        }
    }

    @Test
    void configurationFailureLogsSanitizedSevereRecordAndSurvivesBrokenHandler() {
        Logger logger = Logger.getLogger("com.microsoft.sqlserver.jdbc.PerformanceMetrics.UserOtel");
        Level previous = logger.getLevel();
        List<LogRecord> records = new ArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                records.add(record);
                throw new AssertionError("SECRET logging handler");
            }
            @Override
            public void flush() {}
            @Override
            public void close() {}
        };
        Properties properties = new Properties();
        properties.setProperty("otelEndpoint", "https://SECRET@example.com");
        logger.setLevel(Level.ALL);
        logger.addHandler(handler);
        try {
            assertNull(assertDoesNotThrow(() -> UserOtelConfiguration.create(properties)));
            assertFalse(records.isEmpty());
            assertEquals(Level.SEVERE, records.get(0).getLevel());
            for (LogRecord record : records) {
                assertFalse(record.getMessage().contains("SECRET"));
                assertNull(record.getThrown());
                assertNull(record.getParameters());
            }
        } finally {
            logger.removeHandler(handler);
            logger.setLevel(previous);
        }
    }

    @Test
    void missingProviderIsOptionalUnlessExplicitlyStrict() throws Exception {
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        ClassLoader noProvider = new ClassLoader(original) {
            @Override
            public Enumeration<URL> getResources(String name) throws java.io.IOException {
                if (name.equals("META-INF/services/" + UserOtelTelemetryProvider.class.getName())) {
                    return Collections.enumeration(Collections.<URL>emptyList());
                }
                return super.getResources(name);
            }
        };
        Properties properties = new Properties();
        properties.setProperty("otelEndpoint", "https://localhost:4318");
        Thread.currentThread().setContextClassLoader(noProvider);
        try {
            assertNull(UserOtelConfiguration.create(properties));
            properties.setProperty("otelTelemetryFailOnError", "true");
            SQLServerException failure = assertThrows(SQLServerException.class,
                    () -> UserOtelConfiguration.create(properties));
            assertTrue(failure.getMessage().startsWith("OpenTelemetry setup failed"));
            assertNull(failure.getCause());
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }
}