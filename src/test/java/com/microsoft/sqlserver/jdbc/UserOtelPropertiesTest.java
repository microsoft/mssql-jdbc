/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.*;

import java.sql.DriverPropertyInfo;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import org.junit.jupiter.api.Test;


class UserOtelPropertiesTest {
    @Test
    void registersExactPropertyNames() throws Exception {
        Set<String> names = new HashSet<>();
        for (DriverPropertyInfo info : new SQLServerDriver().getPropertyInfo("jdbc:sqlserver://localhost", null)) {
            names.add(info.name);
        }
        assertTrue(names.containsAll(Arrays.asList("otelEndpoint", "otelAccessTokenCallback", "otelLogLevel",
                "otelMetricExportIntervalSeconds", "otelSpanAttributeFilters", "otelQueueCapacity",
                "otelTelemetryFailOnError")));
        assertFalse(names.contains("otelAccessTokenCallbackClass"));
        assertFalse(names.contains("otelConnectionSpanDurationThreshold"));
        assertFalse(names.contains("otelStatementSpanDurationThreshold"));
        assertTrue(names.contains("otelQueueCapacity"));
    }

    @Test
    void removedDurationOptionsHaveNoDataSourceOrSpiCompatibilityAliases() throws Exception {
        Properties properties = new Properties();
        for (String kind : Arrays.asList("Connection", "Statement")) {
            String suffix = "Otel" + kind + "SpanDurationThreshold";
            assertThrows(NoSuchMethodException.class, () -> SQLServerDataSource.class.getMethod("get" + suffix));
            assertThrows(NoSuchMethodException.class,
                    () -> SQLServerDataSource.class.getMethod("set" + suffix, String.class));
            properties.setProperty("otel" + kind + "SpanDurationThreshold", "SECRET");
        }
        Properties normalized = UserOtelConfiguration.validate(properties);
        assertEquals(
                new HashSet<>(
                        Arrays.asList("otelLogLevel", "otelMetricExportIntervalSeconds", "otelTelemetryFailOnError")),
                normalized.stringPropertyNames());
        assertNull(UserOtelConfiguration.create(properties));
    }

    @Test
    void parserErrorsNeverExposeConfiguredValues() {
        for (String value : Arrays.asList("{duration>SECRET}", "{duration>1E+2147483647}")) {
            IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> UserOtelSpanAttributeFilters.parse(value));
            assertNull(failure.getMessage());
            assertNull(failure.getCause());
        }
    }

    @Test
    void invalidExplicitOptionsFailBeforeUnrelatedConfigurationWithoutLeakingValues() {
        String[][] invalid = {{"otelEndpoint", "https://SECRET@example.com/path"},
                {"otelEndpoint", "http://example.com/?SECRET"}, {"otelEndpoint", "https://example.com/#SECRET"},
                {"otelEndpoint", "file:///SECRET"}, {"otelEndpoint", "https:///SECRET"}, {"otelLogLevel", "3"},
                {"otelLogLevel", "-1"}, {"otelLogLevel", "NaN"}, {"otelMetricExportIntervalSeconds", "0"},
                {"otelMetricExportIntervalSeconds", "-1"}, {"otelMetricExportIntervalSeconds", "2147483648"},
                {"otelMetricExportIntervalSeconds", "1.5"}, {"otelMetricExportIntervalSeconds", "NaN"},
                {"otelQueueCapacity", "0"}, {"otelQueueCapacity", "-1"},
                {"otelQueueCapacity", "1048577"}, {"otelQueueCapacity", "1.5"},
                {"otelAccessTokenCallback", "not a class"}};
        for (String[] option : invalid) {
            SQLServerException error = assertThrows(SQLServerException.class,
                    () -> new SQLServerDriver()
                            .connect("jdbc:sqlserver://localhost;otelTelemetryFailOnError=true;loginTimeout=INVALID;"
                                    + option[0] + "=" + option[1], new Properties()));
            assertEquals("Invalid user telemetry configuration.", error.getMessage(), option[0]);
            assertNull(error.getCause());
        }
        String[][] invalidSpanFilters = {{"otelSpanAttributeFilters", "{}"},
                {"otelSpanAttributeFilters", "{unknown.attribute=2}"},
                {"otelSpanAttributeFilters", "{mssql.statement.retry_count=-1}"}};
        for (String[] option : invalidSpanFilters) {
            SQLServerException error = assertThrows(SQLServerException.class,
                    () -> new SQLServerDriver()
                            .connect("jdbc:sqlserver://localhost;otelTelemetryFailOnError=true;loginTimeout=INVALID;"
                                    + option[0] + "=" + option[1], new Properties()));
            assertEquals("Invalid user telemetry configuration.", error.getMessage(), option[0]);
            assertNull(error.getCause());
        }
    }

    @Test
    void dataSourceDefaultsAndDecimalStringRoundTrip() throws Exception {
        SQLServerDataSource ds = new SQLServerDataSource();
        assertEquals(0, ds.getClass().getMethod("getOtelLogLevel").invoke(ds));
        for (String suffix : Arrays.asList("Endpoint", "AccessTokenCallback", "SpanAttributeFilters")) {
            assertNull(ds.getClass().getMethod("getOtel" + suffix).invoke(ds));
            String value = "value";
            ds.getClass().getMethod("setOtel" + suffix, String.class).invoke(ds, value);
            assertEquals(value, ds.getClass().getMethod("getOtel" + suffix).invoke(ds));
        }
        assertFalse((Boolean) ds.getClass().getMethod("getOtelTelemetryFailOnError").invoke(ds));
        ds.getClass().getMethod("setOtelTelemetryFailOnError", boolean.class).invoke(ds, true);
        assertTrue((Boolean) ds.getClass().getMethod("getOtelTelemetryFailOnError").invoke(ds));
        assertEquals(8192, ds.getClass().getMethod("getOtelQueueCapacity").invoke(ds));
        ds.getClass().getMethod("setOtelQueueCapacity", int.class).invoke(ds, 32);
        assertEquals(32, ds.getClass().getMethod("getOtelQueueCapacity").invoke(ds));
    }

    @Test
    void scopedFiltersAndIntervalNormalizeForSpi() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("otelSpanAttributeFilters",
                "{mssql.driver.connection.open:duration>0.25,mssql.driver.statement.execute:duration>1}");
        Properties normalized = UserOtelConfiguration.validate(properties);
        assertEquals(properties.getProperty("otelSpanAttributeFilters"),
                normalized.getProperty("otelSpanAttributeFilters"));
        assertEquals("60", normalized.getProperty("otelMetricExportIntervalSeconds"));
        SQLServerDataSource ds = new SQLServerDataSource();
        assertEquals(60, ds.getClass().getMethod("getOtelMetricExportIntervalSeconds").invoke(ds));
        ds.getClass().getMethod("setOtelMetricExportIntervalSeconds", int.class).invoke(ds, 5);
        assertEquals(5, ds.getClass().getMethod("getOtelMetricExportIntervalSeconds").invoke(ds));
    }

    @Test
    void malformedFiltersFailClosedWithoutLeakingValues() {
        for (String value : Arrays.asList("", "{}", "{duration>1,}", "{duration>1", "duration>1}", "{{duration>1}}",
                "{mssql.driver.connection:duration>1}", "{mssql.driver.connection.connect:duration>1}",
                "{mssql.driver.statement.prepare:duration>1}", "{mssql.driver.statement.execute.extra:duration>1}",
                "{MSSQL.driver.connection.open:duration>1}", "{mssql.driver.connection.open::duration>1}",
                "{connection.open:duration>1}", "{mssql.driver.connection.open:db.query.text=SECRET}", "{duration==1}",
                "{duration=>1}", "{duration>>1}", "{duration!1}", "{duration>}", "{duration>-1}", "{duration>NaN}",
                "{duration>Infinity}", "{duration>9223372036.854775808}", "{duration>1E+2147483647}",
                "{mssql.statement.outcome>failure}", "{mssql.connection.budget_exhausted=maybe}",
                "{mssql.connection.budget_exhausted>true}", "{duration>1,duration>2}",
                "{duration>1,mssql.span.duration>2}",
                "{mssql.driver.connection.dns:duration>1," + "mssql.driver.connection.dns:duration>2}")) {
            Properties properties = new Properties();
            properties.setProperty("otelSpanAttributeFilters", value);
            SQLServerException failure = assertThrows(SQLServerException.class,
                    () -> UserOtelConfiguration.validate(properties), value);
            assertEquals("Invalid user telemetry configuration.", failure.getMessage());
            assertNull(failure.getCause());
        }
    }

    @Test
    void intervalRangeAndPropertyInfoAreValidated() throws Exception {
        Properties properties = new Properties();
        for (String value : Arrays.asList("1", " 5 ", "2147483647")) {
            properties.setProperty("otelMetricExportIntervalSeconds", value);
            assertEquals(Integer.toString(Integer.parseInt(value.trim())),
                    UserOtelConfiguration.validate(properties).getProperty("otelMetricExportIntervalSeconds"));
        }
        for (String value : Arrays.asList("", "0", "-1", "2147483648", "1.0", "1e2", "Infinity")) {
            properties.setProperty("otelMetricExportIntervalSeconds", value);
            assertThrows(SQLServerException.class, () -> UserOtelConfiguration.validate(properties), value);
        }
        DriverPropertyInfo interval = Arrays
                .stream(new SQLServerDriver().getPropertyInfo("jdbc:sqlserver://localhost", null))
                .filter(info -> "otelMetricExportIntervalSeconds".equals(info.name)).findFirst().get();
        assertEquals("60", interval.value);
        assertNotNull(interval.description);
        assertTrue(interval.description.contains("Positive integer"));
    }

    @Test
    void queueCapacityRangeAndPropertyInfoAreValidated() throws Exception {
        Properties properties = new Properties();
        for (String value : Arrays.asList("1", " 32 ", "8192", "1048576")) {
            properties.setProperty("otelQueueCapacity", value);
            assertEquals(Integer.toString(Integer.parseInt(value.trim())),
                    UserOtelConfiguration.validate(properties).getProperty("otelQueueCapacity"));
        }
        for (String value : Arrays.asList("", "0", "-1", "1048577", "1.5", "NaN", "Infinity")) {
            properties.setProperty("otelQueueCapacity", value);
            assertThrows(SQLServerException.class, () -> UserOtelConfiguration.validate(properties), value);
        }
        DriverPropertyInfo queue = Arrays.stream(new SQLServerDriver()
                .getPropertyInfo("jdbc:sqlserver://localhost", null))
                .filter(info -> "otelQueueCapacity".equals(info.name)).findFirst().get();
        assertEquals("8192", queue.value);
        assertTrue(queue.description.contains("8192"));
    }

    @Test
    void rootKindsAreIndependentAndMissingChildrenDoNotMatch() {
        PerformanceLogEvent connection = filterEvent(false, PerformanceActivity.CONNECTION, 0, 300000000L,
                Collections.emptyMap());
        PerformanceLogEvent statement = filterEvent(true, PerformanceActivity.STATEMENT_INVOCATION, 0, 1000000001L,
                Collections.emptyMap());
        UserOtelSpanAttributeFilters filters = UserOtelSpanAttributeFilters
                .parse("{mssql.driver.connection.open:duration>0.25,mssql.driver.statement.execute:duration>1}");
        assertTrue(filters.matches(connection, Collections.singletonList(connection)));
        assertTrue(filters.matches(statement, Collections.singletonList(statement)));
        UserOtelSpanAttributeFilters childOnly = UserOtelSpanAttributeFilters
                .parse("{mssql.driver.connection.dns:duration>0}");
        assertFalse(childOnly.matches(connection, Collections.singletonList(connection)));
        assertTrue(childOnly.matches(statement, Collections.singletonList(statement)));
    }

    @Test
    void scopedConjunctionUsesTheSameEndCandidateAndGroupsAreOr() {
        PerformanceLogEvent root = filterEvent(true, PerformanceActivity.STATEMENT_INVOCATION, 0, 1,
                Collections.emptyMap());
        PerformanceLogEvent slowInitial = filterEvent(true, PerformanceActivity.STATEMENT_ATTEMPT, 1, 20,
                Collections.singletonMap("mssql.statement.attempt_reason", "initial"));
        PerformanceLogEvent fastRetry = filterEvent(true, PerformanceActivity.STATEMENT_ATTEMPT, 1, 5,
                Collections.singletonMap("mssql.statement.attempt_reason", "configurable_retry"));
        PerformanceLogEvent slowRetry = filterEvent(true, PerformanceActivity.STATEMENT_ATTEMPT, 1, 20,
                Collections.singletonMap("mssql.statement.attempt_reason", "configurable_retry"));
        String conjunction = "mssql.driver.statement.attempt:duration>0.000000010,"
                + "mssql.driver.statement.attempt:mssql.statement.attempt_reason=configurable_retry";
        UserOtelSpanAttributeFilters filters = UserOtelSpanAttributeFilters.parse("{" + conjunction + "}");
        assertFalse(filters.matches(root, Arrays.asList(root, slowInitial, fastRetry)));
        assertTrue(filters.matches(root, Arrays.asList(root, slowInitial, slowRetry)));
        UserOtelSpanAttributeFilters disjunction = UserOtelSpanAttributeFilters
                .parse("{" + conjunction + ",mssql.driver.statement.execute:duration=0.000000001}");
        assertTrue(disjunction.matches(root, Arrays.asList(root, slowInitial, fastRetry)));
        UserOtelSpanAttributeFilters unscoped = UserOtelSpanAttributeFilters
                .parse("{" + conjunction + ",mssql.statement.outcome=failure}");
        assertFalse(unscoped.matches(root, Arrays.asList(root, slowRetry)));
    }

    @Test
    void durationUsesExactNanosecondBoundariesAndDifferentOperatorsAllowBounds() {
        for (long duration : new long[] {0, 9, 10, 11, Long.MAX_VALUE}) {
            PerformanceLogEvent root = filterEvent(false, PerformanceActivity.CONNECTION, 0, duration,
                    Collections.emptyMap());
            for (String operator : Arrays.asList("=", "!=", ">", ">=", "<", "<=")) {
                int compared = Long.compare(duration, 10);
                boolean expected;
                switch (operator) {
                    case "=":
                        expected = compared == 0;
                        break;
                    case "!=":
                        expected = compared != 0;
                        break;
                    case ">":
                        expected = compared > 0;
                        break;
                    case ">=":
                        expected = compared >= 0;
                        break;
                    case "<":
                        expected = compared < 0;
                        break;
                    default:
                        expected = compared <= 0;
                        break;
                }
                assertEquals(expected,
                        UserOtelSpanAttributeFilters
                                .parse("{mssql.driver.connection.open:duration" + operator + "0.000000010}")
                                .matches(root, Collections.singletonList(root)),
                        operator);
            }
            assertEquals(duration > 10, UserOtelSpanAttributeFilters.parse("{duration>0.0000000105}").matches(root,
                    Collections.singletonList(root)));
            assertEquals(duration == Long.MAX_VALUE,
                    UserOtelSpanAttributeFilters.parse("{mssql.span.duration=9223372036.854775807}").matches(root,
                            Collections.singletonList(root)));
            assertEquals(duration == 10,
                    UserOtelSpanAttributeFilters.parse("{duration>=0.000000010,duration<0.000000011}").matches(root,
                            Collections.singletonList(root)));
        }
    }

    @Test
    void safeTypedAttributesAndUnscopedPredicatesRequirePresentValuesOnRoot() {
        Map<String, Object> attributes = new LinkedHashMap<>();
        attributes.put("mssql.connection.retry_count", 2L);
        attributes.put("mssql.connection.application_intent", "ReadOnly");
        attributes.put("mssql.connection.budget_exhausted", false);
        UserOtelSpanAttributeFilters filters = UserOtelSpanAttributeFilters
                .parse("mssql.connection.retry_count>=2,mssql.connection.retry_count<=3,"
                        + "mssql.connection.application_intent!=ReadWrite,mssql.connection.budget_exhausted=FALSE");
        PerformanceLogEvent root = filterEvent(false, PerformanceActivity.CONNECTION, 0, 0, attributes);
        assertTrue(filters.matches(root, Collections.singletonList(root)));
        for (String key : attributes.keySet()) {
            Map<String, Object> missing = new LinkedHashMap<>(attributes);
            missing.remove(key);
            PerformanceLogEvent candidate = filterEvent(false, PerformanceActivity.CONNECTION, 0, 0, missing);
            assertFalse(filters.matches(candidate, Arrays.asList(candidate, root)), key);
            missing.put(key, key.endsWith("retry_count") ? "2" : 2);
            candidate = filterEvent(false, PerformanceActivity.CONNECTION, 0, 0, missing);
            assertFalse(filters.matches(candidate, Collections.singletonList(candidate)), key);
        }
    }

    @Test
    void spanRegistryUsesEveryActualLifecyclePhaseAndRejectsStartCandidates() {
        for (PerformanceActivity activity : PerformanceActivity.values()) {
            boolean statement = activity.statementPhase() != null;
            if (activity.connectionPhase() == null && !statement) {
                continue;
            }
            boolean root = activity == PerformanceActivity.CONNECTION
                    || activity == PerformanceActivity.STATEMENT_INVOCATION;
            PerformanceLogEvent candidate = filterEvent(statement, activity, root ? 0 : 1, 1, Collections.emptyMap());
            String name = UserOtelSpanAttributeFilters.spanName(candidate);
            assertEquals((statement ? "mssql.driver.statement." : "mssql.driver.connection.")
                    + (root ? (statement ? "execute" : "open") : candidate.getPhase()), name);
            assertNotNull(UserOtelSpanAttributeFilters.parse("{" + name + ":duration>0}"));
        }
        PerformanceLogEvent root = filterEvent(false, PerformanceActivity.CONNECTION, 0, 1, Collections.emptyMap());
        PerformanceLogEvent start = new PerformanceLogEvent(PerformanceLogEvent.Type.START, 2, 1, 1, 1,
                PerformanceActivity.DNS, 0, 0, 100, null, null, Collections.emptyMap(), Collections.emptyMap());
        assertFalse(UserOtelSpanAttributeFilters.parse("{mssql.driver.connection.dns:duration>0}").matches(root,
                Arrays.asList(start, root)));
    }

    private static PerformanceLogEvent filterEvent(boolean statement, PerformanceActivity activity, long parent,
            long duration, Map<String, Object> attributes) {
        return new PerformanceLogEvent(PerformanceLogEvent.Type.END, parent == 0 ? 1 : 2, parent, 1, 1,
                statement ? 1 : 0, activity, 0, duration, duration, null, null, attributes, Collections.emptyMap(),
                Collections.emptyList());
    }
}
