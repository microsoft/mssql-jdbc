/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc.otel;

import java.util.logging.Level;
import java.util.logging.Logger;

/** Sanitized diagnostics for telemetry failures that do not affect JDBC operations. */
final class TelemetryFailureLogger {
    private static final Logger LOGGER = Logger
            .getLogger("com.microsoft.sqlserver.jdbc.PerformanceMetrics.UserOtel");

    private TelemetryFailureLogger() {}

    static void warning(String stage, Throwable failure) {
        log(Level.WARNING, stage);
    }

    static void severe(String stage, Throwable failure) {
        log(Level.SEVERE, stage);
    }

    private static void log(Level level, String stage) {
        try {
            if (LOGGER.isLoggable(level)) {
                LOGGER.log(level, "OpenTelemetry failure: " + stage);
            }
        } catch (Throwable failure) {
            rethrowFatal(failure);
        }
    }

    static void rethrowFatal(Throwable failure) {
        if (failure instanceof VirtualMachineError) {
            throw (VirtualMachineError) failure;
        }
        if (failure instanceof ThreadDeath) {
            throw (ThreadDeath) failure;
        }
    }
}
