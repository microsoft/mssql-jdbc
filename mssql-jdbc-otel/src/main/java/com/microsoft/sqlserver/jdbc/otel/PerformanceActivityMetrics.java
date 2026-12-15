/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc.otel;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReferenceArray;

import com.microsoft.sqlserver.jdbc.PerformanceActivity;
import com.microsoft.sqlserver.jdbc.PerformanceLogCallback;
import com.microsoft.sqlserver.jdbc.PerformanceLogEvent;
import com.microsoft.sqlserver.jdbc.StatementType;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;


/** Records bounded all-operation metrics from the same completed lifecycle boundaries used to assemble spans. */
final class PerformanceActivityMetrics {
    private static final String SCHEMA_VERSION = "1.0";
    private static final java.util.List<Double> DURATION_BUCKETS_SECONDS = Arrays.asList(0.0001, 0.00025, 0.0005, 0.001,
            0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0);

    // Closed value sets; the last entry is the fallback for values outside the set.
    private static final String[] STATEMENT_TYPES = {"statement", "prepared_statement", "callable_statement",
            "not_applicable"};
    private static final String[] PROTOCOL_OPERATIONS = {"direct_sql", "direct_sql_batch", "sp_executesql",
            "sp_prepexec", "sp_prepare", "sp_execute", "prepared_batch", "cursor_open", "cursor_prepexec",
            "cursor_execute", "bulk_copy", "not_applicable"};
    // Closed core attempt-reason registries. A root without a single reason must not infer one from a decision
    // event: scheduling a retry does not prove that the attempt began. Such roots use not_applicable.
    private static final String[] RETRY_REASONS = {"retry", "redirect", "failover", "configurable_retry",
            "invalid_handle_retry", "enclave_retry", "not_applicable"};
    private static final String[] AUTH_METHODS = {"sql_password", "entra_password", "entra_integrated",
            "managed_identity", "service_principal_secret", "service_principal_certificate", "interactive",
            "default_credential", "access_token_callback", "access_token", "integrated_kerberos", "integrated_ntlm",
            "integrated_native", "unknown", "not_recorded"};
    private static final String[] OUTCOMES = {"success", "failure", "timeout", "canceled"};
    private static final int SUCCESS = 0;
    private static final int FAILURE = 1;
    private static final Map<String, Integer> STATEMENT_TYPE_INDEX = indexOf(STATEMENT_TYPES);
    private static final Map<String, Integer> PROTOCOL_OPERATION_INDEX = indexOf(PROTOCOL_OPERATIONS);
    private static final Map<String, Integer> RETRY_REASON_INDEX = indexOf(RETRY_REASONS);
    private static final Map<String, Integer> AUTH_METHOD_INDEX = indexOf(AUTH_METHODS);
    private static final Map<String, Integer> OUTCOME_INDEX = indexOf(OUTCOMES);
    // Statement variants also include "no protocol_operation attribute" for non-server-call activities.
    private static final int VARIANTS = Math.max(STATEMENT_TYPES.length * (PROTOCOL_OPERATIONS.length + 1),
            AUTH_METHODS.length);
    // Per activity/variant: base dimensions, one per outcome, one per retry reason.
    private static final int SLOTS = 1 + OUTCOMES.length + RETRY_REASONS.length;
    private static final AtomicReferenceArray<Attributes> ATTRIBUTES = new AtomicReferenceArray<>(
            PerformanceActivity.values().length * VARIANTS * SLOTS);
    // Whether each activity (by ordinal) maps to a "statement." metric activity name.
    private static final boolean[] STATEMENT_ACTIVITIES = statementActivities();

    private static boolean[] statementActivities() {
        PerformanceActivity[] all = PerformanceActivity.values();
        boolean[] result = new boolean[all.length];
        for (PerformanceActivity value : all) {
            String name = activity(value);
            result[value.ordinal()] = name != null && name.startsWith("statement.");
        }
        return result;
    }

    private final LongCounter operations;
    private final DoubleHistogram durations;
    private final LongCounter errors;
    private final LongCounter retries;

    PerformanceActivityMetrics(OpenTelemetry telemetry, String scope) {
        Meter meter = telemetry.getMeter(scope);
        operations = meter.counterBuilder("db.client.operation.count").setUnit("{operation}")
                .setDescription("Completed JDBC driver performance activities").build();
        durations = meter.histogramBuilder("db.client.operation.duration").setUnit("s")
                .setDescription("JDBC driver performance activity duration")
                .setExplicitBucketBoundariesAdvice(DURATION_BUCKETS_SECONDS).build();
        errors = meter.counterBuilder("db.client.operation.error.count").setUnit("{error}")
                .setDescription("Completed JDBC driver performance activities with a terminal error").build();
        retries = meter.counterBuilder("db.client.operation.retry.count").setUnit("{retry}")
                .setDescription("Additional JDBC connection or statement attempts begun").build();
    }

    void record(PerformanceLogEvent event, PerformanceLogCallback callback) {
        if (event.getType() != PerformanceLogEvent.Type.END || event.getDurationNanos() < 0) {
            return;
        }
        String activity = activity(event.getActivity());
        if (activity == null) {
            return;
        }
        // IDs may be unavailable, and callback thread-local metadata is absent on asynchronous routes.
        boolean statement = STATEMENT_ACTIVITIES[event.getActivity().ordinal()];
        Map<String, Object> values = event.getAttributes();
        int variant;
        if (statement) {
            int protocol = PROTOCOL_OPERATIONS.length;
            if (event.getActivity() == PerformanceActivity.STATEMENT_PREPARE
                    || event.getActivity() == PerformanceActivity.STATEMENT_PREPEXEC
                    || event.getActivity() == PerformanceActivity.STATEMENT_EXECUTE) {
                protocol = index(PROTOCOL_OPERATION_INDEX, values.get("mssql.statement.protocol_operation"),
                        PROTOCOL_OPERATIONS.length - 1);
            }
            variant = statementTypeIndex(values, callback) * (PROTOCOL_OPERATIONS.length + 1) + protocol;
        } else {
            variant = index(AUTH_METHOD_INDEX, values.get("mssql.authentication.method"), AUTH_METHODS.length - 1);
        }
        int base = (event.getActivity().ordinal() * VARIANTS + variant) * SLOTS;
        Attributes dimensions = dimensions(base, activity, statement, variant);
        int outcome = outcome(event, statement);
        Attributes outcomeDimensions = derived(base + 1 + outcome, dimensions, "mssql.operation.outcome",
                OUTCOMES[outcome]);
        operations.add(1, outcomeDimensions);
        durations.record(event.getDurationNanos() / 1_000_000_000.0, outcomeDimensions);
        if (outcome != SUCCESS) {
            errors.add(1, dimensions);
        }

        if (event.getParentScopeId() == 0 && event.getScopeId() == event.getRootScopeId()
                && (event.getActivity() == PerformanceActivity.CONNECTION
                        || event.getActivity() == PerformanceActivity.STATEMENT_INVOCATION)) {
            // retry_count can exclude redirects or include decisions that never began another attempt.
            Object value = values.get(statement ? "mssql.statement.attempt_count" : "mssql.connection.attempt_count");
            if (value instanceof Number) {
                long attempts = ((Number) value).longValue();
                if (attempts > 1) {
                    int reason = index(RETRY_REASON_INDEX, values.get("mssql.retry.reason"),
                            RETRY_REASONS.length - 1);
                    retries.add(attempts - 1, derived(base + 1 + OUTCOMES.length + reason, dimensions,
                            "mssql.retry.reason", RETRY_REASONS[reason]));
                }
            }
        }
    }

    // Every dimension comes from a closed set, so each combination's Attributes is built once and then reused.
    private static Attributes dimensions(int slot, String activity, boolean statement, int variant) {
        Attributes cached = ATTRIBUTES.get(slot);
        if (cached != null) {
            return cached;
        }
        AttributesBuilder attributes = Attributes.builder().put("mssql.performance.activity", activity)
                .put("mssql.operation.kind", statement ? "statement" : "connection")
                .put("mssql.telemetry.schema.version", SCHEMA_VERSION);
        if (statement) {
            attributes.put("mssql.statement.type", STATEMENT_TYPES[variant / (PROTOCOL_OPERATIONS.length + 1)]);
            int protocol = variant % (PROTOCOL_OPERATIONS.length + 1);
            if (protocol < PROTOCOL_OPERATIONS.length) {
                attributes.put("mssql.statement.protocol_operation", PROTOCOL_OPERATIONS[protocol]);
            }
        } else {
            attributes.put("mssql.connection.auth_method", AUTH_METHODS[variant]);
        }
        cached = attributes.build();
        ATTRIBUTES.set(slot, cached);
        return cached;
    }

    private static Attributes derived(int slot, Attributes dimensions, String key, String value) {
        Attributes cached = ATTRIBUTES.get(slot);
        if (cached == null) {
            cached = dimensions.toBuilder().put(key, value).build();
            ATTRIBUTES.set(slot, cached);
        }
        return cached;
    }

    private static int outcome(PerformanceLogEvent event, boolean statement) {
        Map<String, Object> values = event.getAttributes();
        Object value = values.get(statement ? "mssql.statement.outcome" : "mssql.connection.outcome");
        if (value == null) {
            value = values.get(statement ? "mssql.statement.attempt_outcome" : "mssql.connection.attempt_outcome");
        }
        Integer index = value instanceof String ? OUTCOME_INDEX.get(value) : null;
        if (index != null) {
            return index;
        }
        Object category = values.get("mssql.error.category");
        if ("timeout".equals(category) || "canceled".equals(category)) {
            return OUTCOME_INDEX.get(category);
        }
        return event.hasException() || category != null ? FAILURE : SUCCESS;
    }

    private static int statementTypeIndex(Map<String, Object> values, PerformanceLogCallback callback) {
        Object metadata = values.get("mssql.statement.type");
        Integer index = metadata instanceof String ? STATEMENT_TYPE_INDEX.get(metadata) : null;
        if (index != null) {
            return index;
        }
        StatementType value = callback == null ? null : callback.getCurrentStatementType();
        if (value == StatementType.PREPARED_STATEMENT) {
            return 1;
        }
        if (value == StatementType.CALLABLE_STATEMENT) {
            return 2;
        }
        return value == StatementType.STATEMENT ? 0 : 3;
    }

    private static int index(Map<String, Integer> allowed, Object value, int fallback) {
        Integer index = value instanceof String ? allowed.get(value) : null;
        return index == null ? fallback : index;
    }

    private static Map<String, Integer> indexOf(String[] values) {
        Map<String, Integer> index = new HashMap<>();
        for (int i = 0; i < values.length; i++) {
            index.put(values[i], i);
        }
        return Collections.unmodifiableMap(index);
    }
    private static String activity(PerformanceActivity value) {
        switch (value) {
            case CONNECTION:
                return "connection.open";
            case PRELOGIN:
                return "connection.prelogin_legacy";
            case CONNECTION_CONFIGURATION:
                return "connection.configuration";
            case CONNECTION_ATTEMPT:
                return "connection.attempt";
            case INSTANCE_DISCOVERY:
                return "connection.instance_discovery";
            case DNS:
                return "connection.dns";
            case SOCKET_CONNECT:
                return "connection.socket_connect";
            case TLS:
                return "connection.tls";
            case LOGIN_EXCHANGE:
                return "connection.login";
            case TOKEN_REQUEST:
                return "connection.token_request";
            case CONNECTION_INITIALIZE:
                return "connection.initialize";
            case CONNECTION_REDIRECT:
                return "connection.redirect";
            case STATEMENT_INVOCATION:
                return "statement.execute";
            case STATEMENT_ATTEMPT:
                return "statement.attempt";
            case STATEMENT_REQUEST_BUILD:
                return "statement.request_build";
            case STATEMENT_FIRST_SERVER_RESPONSE:
                return "statement.first_response";
            case STATEMENT_PREPARE:
                return "statement.server_call.prepare";
            case STATEMENT_PREPEXEC:
                return "statement.server_call.prepexec";
            case STATEMENT_EXECUTE:
                return "statement.server_call.execute";
            case STATEMENT_SERVER_CALL:
                return "statement.server_call";
            default:
                return null;
        }
    }
}
