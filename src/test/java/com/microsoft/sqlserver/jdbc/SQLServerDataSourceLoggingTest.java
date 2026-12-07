/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Scanner;
import java.util.concurrent.TimeUnit;
import java.util.logging.Filter;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.stream.Stream;

import javax.naming.Reference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.JRE;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;


/**
 * Exercises public DataSource tracing and JDBC URL parsing without opening a database connection.
 */
@Tag("Unit")
@ResourceLock("java.util.logging")
public class SQLServerDataSourceLoggingTest {
    private static final String ACCESS_TOKEN = "SYNTHETIC_ACCESS_TOKEN_7f92";
    private static final String KEYSTORE_SECRET = "SYNTHETIC_KEYSTORE_SECRET_1a34";
    private static final String KEYVAULT_CLIENT_KEY = "SYNTHETIC_AKV_CLIENT_KEY_5b67";
    private static final String AAD_SECRET = "SYNTHETIC_AAD_SECRET_8c01";
    private static final String URL_PASSWORD = "SYNTHETIC_URL_PASSWORD_9d12";
    private static final String PASSWORD_CONTROL = "SYNTHETIC_PASSWORD_CONTROL_2d45";
    private static final String TRUSTSTORE_PASSWORD_CONTROL = "SYNTHETIC_TRUSTSTORE_PASSWORD_CONTROL_3e56";
    private static final String CLIENT_KEY_PASSWORD_CONTROL = "SYNTHETIC_CLIENT_KEY_PASSWORD_CONTROL_4f78";
    private static final String URL = "jdbc:sqlserver://example.invalid;user=demo;password=" + URL_PASSWORD
            + ";encrypt=true";

    static Stream<Arguments> dataSources() {
        return Stream.of(Level.FINER, Level.FINEST)
                .flatMap(level -> Stream.of(Arguments.of(level, new SQLServerDataSource()),
                        Arguments.of(level, new SQLServerConnectionPoolDataSource()),
                        Arguments.of(level, new SQLServerXADataSource())));
    }

    /**
     * Covers token/key/secret setters alongside password-named controls using distinct synthetic values.
     */
    @ParameterizedTest
    @MethodSource("dataSources")
    public void testCredentialSettersOmitValues(Level level, SQLServerDataSource ds) {
        try (LogCapture capture = new LogCapture(SQLServerDataSource.loggerExternal, level)) {
            ds.setAccessToken(ACCESS_TOKEN);
            ds.setKeyStoreSecret(KEYSTORE_SECRET);
            ds.setKeyVaultProviderClientKey(KEYVAULT_CLIENT_KEY);
            ds.setAADSecurePrincipalSecret(AAD_SECRET);
            ds.setPassword(PASSWORD_CONTROL);
            ds.setTrustStorePassword(TRUSTSTORE_PASSWORD_CONTROL);
            ds.setClientKeyPassword(CLIENT_KEY_PASSWORD_CONTROL);

            capture.assertOmitted(ACCESS_TOKEN, KEYSTORE_SECRET, KEYVAULT_CLIENT_KEY, AAD_SECRET, PASSWORD_CONTROL,
                    TRUSTSTORE_PASSWORD_CONTROL, CLIENT_KEY_PASSWORD_CONTROL);
        }
    }

    /**
     * Captures getters separately so setter output cannot mask a getter-only regression.
     */
    @ParameterizedTest
    @MethodSource("dataSources")
    public void testCredentialGettersPreserveValuesWithoutTracingThem(Level level, SQLServerDataSource ds) {
        ds.setAccessToken(ACCESS_TOKEN);
        ds.setPassword(PASSWORD_CONTROL);
        ds.setTrustStorePassword(TRUSTSTORE_PASSWORD_CONTROL);

        try (LogCapture capture = new LogCapture(SQLServerDataSource.loggerExternal, level)) {
            assertEquals(ACCESS_TOKEN, ds.getAccessToken());
            assertEquals(PASSWORD_CONTROL, ds.getPassword());
            assertEquals(TRUSTSTORE_PASSWORD_CONTROL, ds.getTrustStorePassword());

            capture.assertOmitted(ACCESS_TOKEN, PASSWORD_CONTROL, TRUSTSTORE_PASSWORD_CONTROL);
        }
    }

    /**
     * URL setters retain the original value but trace only the method invocation.
     */
    @ParameterizedTest
    @MethodSource("dataSources")
    public void testUrlSetterOmitsValue(Level level, SQLServerDataSource ds) {
        try (LogCapture capture = new LogCapture(SQLServerDataSource.loggerExternal, level)) {
            ds.setURL(URL);
            capture.assertOmitted(URL_PASSWORD);
        }
        assertEquals(URL, ds.getURL());
    }

    /**
     * URL getters must not attach the returned URL to their exit record.
     */
    @ParameterizedTest
    @MethodSource("dataSources")
    public void testUrlGetterOmitsValue(Level level, SQLServerDataSource ds) {
        ds.setURL(URL);
        try (LogCapture capture = new LogCapture(SQLServerDataSource.loggerExternal, level)) {
            assertEquals(URL, ds.getURL());
            capture.assertOmitted(URL_PASSWORD);
        }
    }

    /**
     * Omitting URL values must not add parsing or change default/null behavior in the property accessors.
     */
    @ParameterizedTest
    @MethodSource("dataSources")
    public void testUrlTracingDoesNotValidateOrRewriteValues(Level level, SQLServerDataSource ds) {
        try (LogCapture capture = new LogCapture(SQLServerDataSource.loggerExternal, level)) {
            for (String url : Arrays.asList(null, "", "not-a-jdbc-url;password=" + URL_PASSWORD,
                    "jdbc:sqlserver://example.invalid;accessToken=" + ACCESS_TOKEN + ";keyStoreSecret={"
                            + KEYSTORE_SECRET + ";with}}brace}")) {
                ds.setURL(url);
                assertEquals(null == url ? "jdbc:sqlserver://" : url, ds.getURL());
            }
            capture.assertOmitted(URL_PASSWORD, ACCESS_TOKEN, KEYSTORE_SECRET);
        }
    }

    /**
     * References retain their URL for reconstruction, but neither a formatter nor a raw handler should receive it.
     */
    @ParameterizedTest
    @MethodSource("dataSources")
    public void testReferenceTracingOmitsUrl(Level level, SQLServerDataSource ds) {
        ds.setURL(URL);
        ds.setAccessToken(ACCESS_TOKEN);
        try (LogCapture capture = new LogCapture(SQLServerDataSource.loggerExternal, level)) {
            Reference reference = ds.getReference();
            assertEquals(URL, reference.get("dataSourceURL").getContent());
            capture.assertOmitted(URL_PASSWORD, ACCESS_TOKEN);
        }
    }

    /**
     * Ordinary property values and method tracing remain available at both detailed logging levels.
     */
    @ParameterizedTest
    @MethodSource("dataSources")
    public void testOrdinaryPropertiesRemainTraceable(Level level, SQLServerDataSource ds) {
        try (LogCapture capture = new LogCapture(SQLServerDataSource.loggerExternal, level)) {
            ds.setApplicationName("TRACEABLE_APPLICATION");
            assertEquals("TRACEABLE_APPLICATION", ds.getApplicationName());
            assertTrue(capture.output.toString().contains("TRACEABLE_APPLICATION"));
            assertTrue(capture.records.stream().anyMatch(record -> null != record.getParameters()
                    && Arrays.asList(record.getParameters()).contains("TRACEABLE_APPLICATION")));
        }
    }

    /**
     * Callback objects are opaque to tracing; formatting them could execute application-defined toString().
     */
    @ParameterizedTest
    @ValueSource(strings = {"FINER", "FINEST"})
    public void testCallbackIsNotFormatted(String levelName) {
        SQLServerAccessTokenCallback callback = new SQLServerAccessTokenCallback() {
            @Override
            public SqlAuthenticationToken getAccessToken(String spn, String stsurl) {
                throw new AssertionError("Tracing must not invoke the callback");
            }

            @Override
            public String toString() {
                throw new AssertionError("Tracing must not format the callback");
            }
        };
        SQLServerDataSource ds = new SQLServerDataSource();
        try (LogCapture capture = new LogCapture(SQLServerDataSource.loggerExternal, Level.parse(levelName))) {
            ds.setAccessTokenCallback(callback);
            assertSame(callback, ds.getAccessTokenCallback());
            assertFalse(capture.records.isEmpty(), "Expected callback method tracing");
        }
    }

    static Stream<Arguments> urlProperties() {
        List<Arguments> cases = new ArrayList<>();
        for (Level level : Arrays.asList(Level.FINE, Level.FINER, Level.FINEST)) {
            for (String name : Arrays.asList("password", "trustStorePassword", "clientKeyPassword", "keyStoreSecret",
                    "keyVaultProviderClientKey", "AADSecurePrincipalSecret")) {
                // Cover delimiter, end-of-input, and brace-escaped parser transitions independently.
                cases.add(Arguments.of(level, name, "SYNTHETIC_URL_VALUE", "SYNTHETIC_URL_VALUE;"));
                cases.add(Arguments.of(level, name, "SYNTHETIC_URL_VALUE", "SYNTHETIC_URL_VALUE"));
                cases.add(Arguments.of(level, name, "SYNTHETIC_URL_VALUE;with}brace",
                        "{SYNTHETIC_URL_VALUE;with}}brace};"));
                cases.add(Arguments.of(level, name, "SYNTHETIC_URL_VALUE;with}brace",
                        "{SYNTHETIC_URL_VALUE;with}}brace}"));
            }
        }
        return cases.stream();
    }

    /**
     * Parses mixed-case credential names in every value branch while checking that ordinary diagnostics survive.
     */
    @ParameterizedTest
    @MethodSource("urlProperties")
    public void testUrlParserOmitsCredentialValues(Level level, String name, String expected,
            String encoded) throws SQLServerException {
        Logger logger = Logger.getAnonymousLogger();
        try (LogCapture capture = new LogCapture(logger, level)) {
            Properties properties = Util.parseUrl("jdbc:sqlserver://example.invalid;"
                    + "applicationName=TRACEABLE_URL_APPLICATION;" + name.toUpperCase(Locale.ENGLISH) + "=" + encoded,
                    logger);
            assertNotNull(properties);
            assertEquals(expected, properties.getProperty(name));
            assertTrue(capture.output.toString().contains("TRACEABLE_URL_APPLICATION"));
            capture.assertOmitted("SYNTHETIC_URL_VALUE");
        }
    }

    /**
     * Sharing the classification must not make driver-only URL parsing depend on the optional JNDI module.
     * Java 8 has no module system, so this check only applies to Java 9 and later.
     */
    @Test
    @EnabledForJreRange(min = JRE.JAVA_9, disabledReason = "Java 8 has no module system or --limit-modules option")
    public void testDriverUrlParsingWithoutNamingModule() throws Exception {
        String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        String java = Paths.get(System.getProperty("java.home"), "bin", executable).toString();
        String classPath = Paths.get(getClass().getProtectionDomain().getCodeSource().getLocation().toURI())
                + File.pathSeparator
                + Paths.get(SQLServerDriver.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Process process = new ProcessBuilder(java, "--limit-modules", "java.sql,java.logging", "-cp", classPath,
                DriverUrlParsing.class.getName()).redirectErrorStream(true).start();
        try {
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Driver-only URL parsing did not finish");
            try (Scanner output = new Scanner(process.getInputStream(), "UTF-8").useDelimiter("\\A")) {
                assertEquals(0, process.exitValue(), output.hasNext() ? output.next() : "");
            }
        } finally {
            process.destroyForcibly();
        }
    }

    /**
     * Runs in a separate JVM so DataSource classes cannot be supplied by the test runner's module graph.
     */
    public static final class DriverUrlParsing {
        public static void main(String[] args) throws SQLServerException {
            Logger.getLogger("com.microsoft.sqlserver.jdbc.internals.SQLServerDriver").setLevel(Level.FINE);
            if (!new SQLServerDriver().acceptsURL("jdbc:sqlserver://example.invalid;keyStoreSecret=SYNTHETIC_VALUE;")) {
                throw new AssertionError("Expected a recognized JDBC URL");
            }
        }
    }

    /**
     * Captures both formatter output and original records; restores the shared logger even when an assertion fails.
     */
    private static final class LogCapture extends Handler implements AutoCloseable {
        private final Logger logger;
        private final Level originalLevel;
        private final Filter originalFilter;
        private final boolean originalUseParentHandlers;
        private final Handler[] originalHandlers;
        private final List<LogRecord> records = new ArrayList<>();
        private final StringBuilder output = new StringBuilder();
        private final SimpleFormatter formatter = new SimpleFormatter();

        LogCapture(Logger logger, Level level) {
            this.logger = logger;
            originalLevel = logger.getLevel();
            originalFilter = logger.getFilter();
            originalUseParentHandlers = logger.getUseParentHandlers();
            originalHandlers = logger.getHandlers();
            for (Handler handler : originalHandlers) {
                logger.removeHandler(handler);
            }
            logger.setUseParentHandlers(false);
            logger.setFilter(null);
            logger.setLevel(level);
            setLevel(Level.ALL);
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            if (isLoggable(record)) {
                records.add(record);
                output.append(formatter.format(record));
            }
        }

        void assertOmitted(String... values) {
            assertFalse(records.isEmpty(), "Expected method or property tracing to remain enabled");
            for (String value : values) {
                assertFalse(output.toString().contains(value), "Formatted output must omit credential values");
                for (LogRecord record : records) {
                    assertFalse(record.getMessage().contains(value), "Log messages must omit credential values");
                    assertFalse(Arrays.deepToString(record.getParameters()).contains(value),
                            "Raw log parameters must omit credential values");
                }
            }
        }

        @Override
        public void flush() {
            // All output is captured synchronously in memory.
        }

        @Override
        public void close() {
            logger.removeHandler(this);
            logger.setLevel(originalLevel);
            logger.setFilter(originalFilter);
            logger.setUseParentHandlers(originalUseParentHandlers);
            for (Handler handler : originalHandlers) {
                logger.addHandler(handler);
            }
        }
    }
}
