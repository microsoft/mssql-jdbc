/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;


/**
 * Internal provider API for immutable, SDK-independent user span selection. This is not a JDBC application API.
 * Unscoped predicates are ANDed on the root END. Scoped predicates are grouped by exact emitted span name and ANDed
 * on the same candidate END span. Groups of the root's operation kind are ORed; groups of the other kind are ignored.
 * A configured group of the root kind with no matching candidate (including a missing child) does not match. Selection
 * retains a complete valid tree, never only the qualifying child. Tree validation, levels, and sampling remain the
 * provider's responsibility; metrics are never filtered. Duration is decimal seconds compared exactly to nanoseconds.
 */
public final class UserOtelSpanAttributeFilters {
    private static final String CONNECTION = "mssql.driver.connection.";
    private static final String STATEMENT = "mssql.driver.statement.";
    private static final Set<String> CONNECTION_PHASES = values("open", "attempt", "configuration",
            "instance_discovery", "dns", "socket_connect", "prelogin", "tls", "login", "token_acquisition", "redirect",
            "initialize", "unknown");
    private static final Set<String> STATEMENT_PHASES = values("execute", "attempt", "request_build", "server_call",
            "first_response", "unknown");
    private static final Set<String> NUMERIC = values("duration", "mssql.span.duration", "mssql.connection.attempt",
            "mssql.connection.attempt_count", "mssql.connection.retry_count", "mssql.connection.redirect_count",
            "mssql.connection.login_timeout", "mssql.connection.socket_timeout", "mssql.connection.connect_retry_count",
            "mssql.connection.connect_retry_interval", "mssql.statement.attempt", "mssql.statement.attempt_count",
            "mssql.statement.retry_count", "mssql.statement.parameter_count", "mssql.statement.batch_size",
            "mssql.statement.query_timeout", "mssql.statement.update_count");
    private static final Set<String> BOOLEAN = values("mssql.connection.trust_server_certificate",
            "mssql.connection.multi_subnet_failover", "mssql.connection.transparent_network_ip_resolution",
            "mssql.connection.budget_exhausted");
    private static final Set<String> STRING = values("mssql.connection.application_intent",
            "mssql.connection.attempt_reason", "mssql.connection.attempt_outcome", "mssql.connection.outcome",
            "mssql.connection.failure_phase", "mssql.connection.redirect.type", "mssql.statement.type",
            "mssql.statement.api", "mssql.statement.operation", "mssql.statement.result_kind",
            "mssql.statement.attempt_reason", "mssql.statement.attempt_outcome", "mssql.statement.outcome",
            "mssql.statement.failure_phase", "mssql.statement.response_buffering", "mssql.statement.protocol",
            "mssql.statement.protocol_operation");
    private static final Pattern EXPRESSION = Pattern
            .compile("(?:(mssql\\.driver\\.[a-z_.]+)\\s*:\\s*)?([a-z_.]+)\\s*(>=|<=|!=|>|<|=)\\s*([^{}:,<>=!]+)");
    private final List<Predicate> rootPredicates = new ArrayList<>();
    private final Map<String, List<Predicate>> groups = new LinkedHashMap<>();
    private final String canonical;

    private UserOtelSpanAttributeFilters(String raw) {
        if (raw == null) {
            canonical = null;
            return;
        }
        String value = raw.trim();
        if (value.startsWith("{") && value.endsWith("}")) {
            value = value.substring(1, value.length() - 1).trim();
        }
        if (value.isEmpty()) {
            throw new IllegalArgumentException();
        }
        Set<String> seen = new HashSet<>();
        StringBuilder normalized = new StringBuilder("{");
        for (String entry : value.split(",", -1)) {
            Matcher expression = EXPRESSION.matcher(entry.trim());
            if (!expression.matches()) {
                throw new IllegalArgumentException();
            }
            String scope = expression.group(1);
            String key = expression.group(2);
            String operator = expression.group(3);
            String expected = expression.group(4).trim();
            if (scope != null && !validSpanName(scope)) {
                throw new IllegalArgumentException();
            }
            Predicate predicate = new Predicate(key, operator, expected);
            String identityKey = predicate.duration ? "duration" : key;
            if (!seen.add(scope + ":" + identityKey + operator)) {
                throw new IllegalArgumentException();
            }
            if (scope == null) {
                rootPredicates.add(predicate);
            } else {
                groups.computeIfAbsent(scope, ignored -> new ArrayList<>()).add(predicate);
            }
            if (normalized.length() > 1) {
                normalized.append(',');
            }
            if (scope != null) {
                normalized.append(scope).append(':');
            }
            normalized.append(key).append(operator).append(predicate.expected);
        }
        canonical = normalized.append('}').toString();
    }

    /**
     * Parses and validates exact span scopes, safe attribute keys, operators and typed values. Duplicate scope/key/
     * operator entries are rejected; different scopes or different operators on the same key are allowed.
     * Braces are optional for existing unscoped configurations. String/boolean predicates support only = and !=;
     * numeric predicates also support &gt;, &gt;=, &lt; and &lt;=. Missing or incorrectly typed attributes never match.
     *
     * @param raw
     *        configured filters, or null to disable selection
     * @return immutable parsed selection
     * @throws IllegalArgumentException
     *         for invalid configuration; no configuration values are included in the exception
     */
    public static UserOtelSpanAttributeFilters parse(String raw) {
        try {
            return new UserOtelSpanAttributeFilters(raw);
        } catch (IllegalArgumentException | ArithmeticException failure) {
            // Decimal parser diagnostics can contain input characters. Keep this shared SPI boundary sanitized too.
            throw new IllegalArgumentException();
        }
    }

    /**
     * Returns the validated canonical representation for the provider SPI.
     *
     * @return normalized filters, or null when not configured
     */
    public String canonical() {
        return canonical;
    }

    /**
     * Returns the exact bounded span name shared by selection and provider replay. Unknown child phases map to unknown.
     *
     * @param event
     *        lifecycle event
     * @return emitted span name
     */
    public static String spanName(PerformanceLogEvent event) {
        boolean statement = event.getStatementId() != 0;
        String phase = event.getParentScopeId() == 0 ? (statement ? "execute" : "open") : event.getPhase();
        Set<String> phases = statement ? STATEMENT_PHASES : CONNECTION_PHASES;
        // Root names are not child phases, even if untrusted event metadata claims otherwise.
        if (!phases.contains(phase)
                || (event.getParentScopeId() != 0 && ("open".equals(phase) || "execute".equals(phase)))) {
            phase = "unknown";
        }
        return (statement ? STATEMENT : CONNECTION) + phase;
    }

    /**
     * Evaluates root and scoped predicates against END events in an already validated complete tree.
     *
     * @param root
     *        connection or statement root END
     * @param candidates
     *        complete tree's END events, including root
     * @return whether the entire tree qualifies for export
     */
    public boolean matches(PerformanceLogEvent root, Iterable<PerformanceLogEvent> candidates) {
        if (root.getType() != PerformanceLogEvent.Type.END || !all(rootPredicates, root)) {
            return false;
        }
        String prefix = root.getStatementId() == 0 ? CONNECTION : STATEMENT;
        boolean relevant = false;
        for (Map.Entry<String, List<Predicate>> group : groups.entrySet()) {
            if (!group.getKey().startsWith(prefix)) {
                continue;
            }
            relevant = true;
            for (PerformanceLogEvent candidate : candidates) {
                if (candidate.getType() == PerformanceLogEvent.Type.END && group.getKey().equals(spanName(candidate))
                        && all(group.getValue(), candidate)) {
                    return true;
                }
            }
        }
        return !relevant;
    }

    private static boolean validSpanName(String name) {
        return name.startsWith(CONNECTION) && CONNECTION_PHASES.contains(name.substring(CONNECTION.length()))
                || name.startsWith(STATEMENT) && STATEMENT_PHASES.contains(name.substring(STATEMENT.length()));
    }

    private static Set<String> values(String... values) {
        return new HashSet<>(Arrays.asList(values));
    }

    private static boolean all(List<Predicate> predicates, PerformanceLogEvent candidate) {
        for (Predicate predicate : predicates) {
            if (!predicate.matches(candidate)) {
                return false;
            }
        }
        return true;
    }

    private static final class Predicate {
        final String key;
        final String operator;
        final String expected;
        final BigDecimal number;
        final boolean duration;

        Predicate(String key, String operator, String value) {
            this.key = key;
            this.operator = operator;
            duration = "duration".equals(key) || "mssql.span.duration".equals(key);
            if (NUMERIC.contains(key)) {
                BigDecimal decimal = new BigDecimal(value);
                if (decimal.signum() < 0 || (duration
                        && decimal.scaleByPowerOfTen(9).compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) > 0)) {
                    throw new IllegalArgumentException();
                }
                number = duration ? decimal.scaleByPowerOfTen(9) : decimal;
                expected = decimal.stripTrailingZeros().toString();
            } else {
                number = null;
                if (!("=".equals(operator) || "!=".equals(operator)) || value.isEmpty()) {
                    throw new IllegalArgumentException();
                }
                if (BOOLEAN.contains(key)) {
                    if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
                        throw new IllegalArgumentException();
                    }
                    expected = value.toLowerCase(Locale.US);
                } else if (STRING.contains(key)) {
                    expected = value;
                } else {
                    throw new IllegalArgumentException();
                }
            }
        }

        boolean matches(PerformanceLogEvent candidate) {
            Object actual = duration ? candidate.getDurationNanos() : candidate.getAttributes().get(key);
            if (actual == null) {
                return false;
            }
            int comparison;
            if (number != null) {
                if (!(actual instanceof Number)) {
                    return false;
                }
                try {
                    comparison = new BigDecimal(actual.toString()).compareTo(number);
                } catch (NumberFormatException e) {
                    return false;
                }
            } else {
                if (BOOLEAN.contains(key) ? !(actual instanceof Boolean) : !(actual instanceof String)) {
                    return false;
                }
                comparison = expected.equals(actual.toString()) ? 0 : 1;
            }
            switch (operator) {
                case "=":
                    return comparison == 0;
                case "!=":
                    return comparison != 0;
                case ">":
                    return comparison > 0;
                case ">=":
                    return comparison >= 0;
                case "<":
                    return comparison < 0;
                case "<=":
                    return comparison <= 0;
                default:
                    return false;
            }
        }
    }
}
