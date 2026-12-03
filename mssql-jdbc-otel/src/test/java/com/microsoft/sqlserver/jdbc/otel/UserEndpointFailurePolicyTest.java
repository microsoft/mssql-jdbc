/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc.otel;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.microsoft.sqlserver.jdbc.PerformanceLogCallback;

class UserEndpointFailurePolicyTest {
    @Test
    void metricsOnlyDeliveryFailureMakesExplicitFlushFailWithoutEscapingPublish() throws Exception {
        try (UserEndpointTelemetryTest.Collector collector = new UserEndpointTelemetryTest.Collector()) {
            collector.server.removeContext("/");
            collector.server.createContext("/", exchange -> {
                try {
                    exchange.sendResponseHeaders(503, -1);
                } finally {
                    exchange.close();
                }
            });
            PerformanceLogCallback callback = new UserEndpointTelemetryProvider().create(collector.options(0));
            assertNotNull(callback);
            assertDoesNotThrow(() -> UserEndpointTelemetryTest.tree(callback, 9010, true, false, 10));
            assertFalse(UserEndpointTelemetryProvider.forceFlush(Duration.ofSeconds(10)));
        }
    }

    @AfterEach
    void close() {
        UserEndpointTelemetryProvider.shutdown();
    }

    @Test
    void strictModeInitializesSdkAndExportsNormally() throws Exception {
        try (UserEndpointTelemetryTest.Collector collector = new UserEndpointTelemetryTest.Collector()) {
            Properties options = collector.options(2);
            options.setProperty("otelTelemetryFailOnError", "true");
            PerformanceLogCallback callback = assertDoesNotThrow(
                    () -> new UserEndpointTelemetryProvider().create(options));
            assertNotNull(callback);
            UserEndpointTelemetryTest.tree(callback, 9001, true, false, 10);
            assertTrue(UserEndpointTelemetryProvider.forceFlush(Duration.ofSeconds(10)));
            assertFalse(collector.requests.isEmpty());
        }
    }

    @Test
    void invalidSetupDoesNotEscapeUnlessStrictEvenWithHostileLogger() {
        Logger logger = Logger.getLogger("com.microsoft.sqlserver.jdbc.PerformanceMetrics.UserOtel");
        Level previous = logger.getLevel();
        List<LogRecord> records = new ArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                records.add(record);
                throw new AssertionError("SECRET handler");
            }
            @Override
            public void flush() {}
            @Override
            public void close() {}
        };
        logger.setLevel(Level.ALL);
        logger.addHandler(handler);
        try {
            Properties options = new Properties();
            options.setProperty("otelEndpoint", "SECRET");
            options.setProperty("otelLogLevel", "SECRET");
            assertNull(assertDoesNotThrow(() -> new UserEndpointTelemetryProvider().create(options)));
            options.setProperty("otelTelemetryFailOnError", "true");
            IllegalStateException failure = assertThrows(IllegalStateException.class,
                    () -> new UserEndpointTelemetryProvider().create(options));
            assertFalse(failure.getMessage().contains("SECRET"));
            assertNull(failure.getCause());
            assertFalse(records.isEmpty());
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
    void sdkSetupFailureIsObservableOnlyWhenStrict() {
        Properties options = new Properties();
        options.setProperty("otelEndpoint", "ftp://localhost:4318");
        options.setProperty("otelLogLevel", "0");
        assertNotNull(assertDoesNotThrow(() -> new UserEndpointTelemetryProvider().create(options)));
        options.setProperty("otelTelemetryFailOnError", "true");
        assertThrows(IllegalStateException.class, () -> new UserEndpointTelemetryProvider().create(options));
    }
}