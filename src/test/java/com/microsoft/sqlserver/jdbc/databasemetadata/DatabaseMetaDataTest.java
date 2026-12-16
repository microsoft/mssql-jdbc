/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc.databasemetadata;

import static org.junit.Assert.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.jar.Attributes;
import java.util.jar.Manifest;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.runner.JUnitPlatform;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;

import com.microsoft.sqlserver.jdbc.RandomUtil;
import com.microsoft.sqlserver.jdbc.SQLServerConnection;
import com.microsoft.sqlserver.jdbc.SQLServerDataSource;
import com.microsoft.sqlserver.jdbc.SQLServerDatabaseMetaData;
import com.microsoft.sqlserver.jdbc.SQLServerException;
import com.microsoft.sqlserver.jdbc.SQLServerPreparedStatement;
import com.microsoft.sqlserver.jdbc.SQLServerResultSet;
import com.microsoft.sqlserver.jdbc.StringUtils;
import com.microsoft.sqlserver.jdbc.TestResource;
import com.microsoft.sqlserver.jdbc.TestUtils;
import com.microsoft.sqlserver.testframework.AbstractSQLGenerator;
import com.microsoft.sqlserver.testframework.AbstractTest;
import com.microsoft.sqlserver.testframework.Constants;
import com.microsoft.sqlserver.testframework.PrepUtil;
import com.microsoft.sqlserver.testframework.vectorJsonTest;


/**
 * Test class for testing DatabaseMetaData.
 */
@RunWith(JUnitPlatform.class)
public class DatabaseMetaDataTest extends AbstractTest {

    private static final String uuid = UUID.randomUUID().toString().replaceAll("-", "");
    private static final String tableName = RandomUtil.getIdentifier("DBMetadataTable");
    private static final String functionName = RandomUtil.getIdentifier("DBMetadataFunction");
    private static final String newUserName = "newUser" + uuid;
    private static final String schema = "schema_demo" + uuid;
    private static final String escapedSchema = "schema\\_demo" + uuid;
    private static final String tableNameWithSchema = schema + ".resource";
    private static final String sprocWithSchema = schema + ".updateresource";
    private static Map<Integer, String> getColumnsDWColumns = null;
    private static Map<Integer, String> getImportedKeysDWColumns = null;
    private static final String TABLE_CAT = "TABLE_CAT";
    private static final String TABLE_SCHEM = "TABLE_SCHEM";
    private static final String TABLE_NAME = "TABLE_NAME";
    private static final String COLUMN_NAME = "COLUMN_NAME";
    private static final String DATA_TYPE = "DATA_TYPE";
    private static final String TYPE_NAME = "TYPE_NAME";
    private static final String COLUMN_SIZE = "COLUMN_SIZE";
    private static final String BUFFER_LENGTH = "BUFFER_LENGTH";
    private static final String DECIMAL_DIGITS = "DECIMAL_DIGITS";
    private static final String NUM_PREC_RADIX = "NUM_PREC_RADIX";
    private static final String NULLABLE = "NULLABLE";
    private static final String REMARKS = "REMARKS";
    private static final String COLUMN_DEF = "COLUMN_DEF";
    private static final String SQL_DATA_TYPE = "SQL_DATA_TYPE";
    private static final String SQL_DATETIME_SUB = "SQL_DATETIME_SUB";
    private static final String CHAR_OCTET_LENGTH = "CHAR_OCTET_LENGTH";
    private static final String ORDINAL_POSITION = "ORDINAL_POSITION";
    private static final String IS_NULLABLE = "IS_NULLABLE";
    private static final String SCOPE_CATALOG = "SCOPE_CATALOG";
    private static final String SCOPE_SCHEMA = "SCOPE_SCHEMA";
    private static final String SCOPE_TABLE = "SCOPE_TABLE";
    private static final String SOURCE_DATA_TYPE = "SOURCE_DATA_TYPE";
    private static final String IS_AUTOINCREMENT = "IS_AUTOINCREMENT";
    private static final String IS_GENERATEDCOLUMN = "IS_GENERATEDCOLUMN";
    private static final String SS_IS_SPARSE = "SS_IS_SPARSE";
    private static final String SS_IS_COLUMN_SET = "SS_IS_COLUMN_SET";
    private static final String SS_UDT_CATALOG_NAME = "SS_UDT_CATALOG_NAME";
    private static final String SS_UDT_SCHEMA_NAME = "SS_UDT_SCHEMA_NAME";
    private static final String SS_UDT_ASSEMBLY_TYPE_NAME = "SS_UDT_ASSEMBLY_TYPE_NAME";
    private static final String SS_XML_SCHEMACOLLECTION_CATALOG_NAME = "SS_XML_SCHEMACOLLECTION_CATALOG_NAME";
    private static final String SS_XML_SCHEMACOLLECTION_SCHEMA_NAME = "SS_XML_SCHEMACOLLECTION_SCHEMA_NAME";
    private static final String SS_XML_SCHEMACOLLECTION_NAME = "SS_XML_SCHEMACOLLECTION_NAME";

    @ParameterizedTest
    @ValueSource(strings = {"regular", "azureCombined", "azureFallback"})
    public void testIndexInfoExcludesOnlyRowstoreNonKeyColumns(String path) throws Exception {
        SQLServerConnection con = mock(SQLServerConnection.class);
        SQLServerPreparedStatement first = mock(SQLServerPreparedStatement.class);
        SQLServerPreparedStatement result = mock(SQLServerPreparedStatement.class);
        boolean azureDW = !"regular".equals(path);
        java.lang.reflect.Method isAzureDW = SQLServerConnection.class.getDeclaredMethod("isAzureDW");
        isAzureDW.setAccessible(true);
        when((Boolean) isAzureDW.invoke(con)).thenReturn(azureDW);
        if (azureDW) {
            when(con.prepareStatement(anyString())).thenReturn(first, result);
            if ("azureFallback".equals(path)) {
                when(first.executeQuery()).thenThrow(new SQLException("Stored procedure failed"));
            } else {
                when(first.executeQuery()).thenReturn(mock(SQLServerResultSet.class));
            }
        } else {
            when(con.prepareStatement(anyString())).thenReturn(result);
        }
        when(result.executeQuery()).thenReturn(mock(SQLServerResultSet.class));
        new SQLServerDatabaseMetaData(con).getIndexInfo(null, "dbo", "t1", false, false);

        ArgumentCaptor<String> query = ArgumentCaptor.forClass(String.class);
        verify(con, times(azureDW ? 2 : 1)).prepareStatement(query.capture());
        String sql = query.getValue();
        assertTrue(sql.contains("i.type NOT IN (1, 2)"));
        assertFalse(sql.contains("i.type IN (5, 6)"));
        assertFalse(sql.contains("is_included_column"), "Spatial and columnstore columns can be flagged included");
        assertTrue(sql.contains("ic.index_column_id"));
        assertTrue(sql.contains("i.type AS TYPE"), "Preserve the existing SQL Server index type values");
        if ("azureFallback".equals(path)) {
            assertTrue(sql.contains("ic.key_ordinal <> 0 OR i.type NOT IN (1, 2)"));
        } else {
            assertTrue(sql.contains("ic.key_ordinal = 0 AND i.type NOT IN (1, 2)"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Tag(Constants.xAzureSQLDW)
    public void testGetIndexInfoReleasesStatements(boolean consumeAllRows) throws Exception {
        String table = RandomUtil.getIdentifier("IndexInfoStatementCleanup");
        String escapedTable = AbstractSQLGenerator.escapeIdentifier(table);
        try (SQLServerConnection con = (SQLServerConnection) getConnection(); Statement setup = con.createStatement()) {
            setup.execute("CREATE TABLE " + escapedTable + " (id INT NOT NULL PRIMARY KEY)");
            try {
                DatabaseMetaData metadata = con.getMetaData();
                Field listenersField = SQLServerConnection.class.getDeclaredField("reconnectListeners");
                listenersField.setAccessible(true);
                List<?> listeners = (List<?>) listenersField.get(con);
                // Warm the fallback's cached callable statement before checking for per-call growth.
                try (ResultSet rs = metadata.getIndexInfo(con.getCatalog(), null, table, false, false)) {
                    assertTrue(rs.next());
                }
                int baseline = listeners.size();
                for (int i = 0; i < 10; i++) {
                    Statement internalStatement;
                    try (ResultSet rs = metadata.getIndexInfo(con.getCatalog(), null, table, false, false)) {
                        internalStatement = rs.getStatement();
                        assertNotNull(internalStatement);
                        assertTrue(rs.next(), "Index metadata must remain readable until the result set is closed");
                        if (consumeAllRows) {
                            while (rs.next()) {
                                rs.getString("INDEX_NAME");
                            }
                        }
                    }
                    if (!(internalStatement instanceof CallableStatement)) {
                        assertTrue(internalStatement.isClosed(), "Closing index metadata must close its statement");
                    }
                    assertEquals(baseline, listeners.size(), "getIndexInfo must not retain a statement per call");
                }
            } finally {
                TestUtils.dropTableIfExists(escapedTable, setup);
            }
        }
    }

    /**
     * Verify DatabaseMetaData#isWrapperFor and DatabaseMetaData#unwrap.
     * 
     * @throws SQLException
     */
    @Test
    public void testDatabaseMetaDataWrapper() throws SQLException {
        try (Connection con = getConnection()) {
            DatabaseMetaData databaseMetaData = con.getMetaData();
            assertTrue(databaseMetaData.isWrapperFor(DatabaseMetaData.class));
            assertSame(databaseMetaData, databaseMetaData.unwrap(DatabaseMetaData.class));
        }
    }

    /**
     * Testing if driver version is matching with manifest file or not. Will be useful while releasing preview / RTW
     * release.
     * 
     * //TODO: OSGI: Test for capability 1.7 for JDK 1.7 and 1.8 for 1.8 //Require-Capability:
     * osgi.ee;filter:="(&(osgi.ee=JavaSE)(version=1.8))" //String capability =
     * attributes.getValue("Require-Capability");
     * 
     * @throws SQLException
     *         SQL Exception
     * @throws IOException
     *         IOExcption
     */
    @Test
    @Tag(Constants.xGradle)
    public void testDriverVersion() throws SQLException, IOException {
        String manifestFile = TestUtils.getCurrentClassPath() + "META-INF/MANIFEST.MF";
        manifestFile = manifestFile.replace("test-classes", "classes");

        File f = new File(manifestFile);

        try (InputStream in = new BufferedInputStream(new FileInputStream(f))) {
            Manifest manifest = new Manifest(in);
            Attributes attributes = manifest.getMainAttributes();
            String buildVersion = attributes.getValue("Bundle-Version");

            try (Connection conn = getConnection()) {
                DatabaseMetaData dbmData = conn.getMetaData();
                String driverVersion = dbmData.getDriverVersion();

                // boolean isSnapshot = buildVersion.contains("SNAPSHOT");

                // Removing all dots & chars easy for comparing.
                driverVersion = driverVersion.replaceAll("[^0-9]", "");
                buildVersion = buildVersion.replaceAll("[^0-9]", "");

                // Not comparing last build number. We will compare only major.minor.patch
                driverVersion = driverVersion.substring(0, 3);
                buildVersion = buildVersion.substring(0, 3);

                int intBuildVersion = Integer.valueOf(buildVersion);
                int intDriverVersion = Integer.valueOf(driverVersion);
                assertTrue(intDriverVersion == intBuildVersion, TestResource.getResource("R_buildVersionError"));
            }
        }
    }

    @Test
    public void testDatabaseCompatibilityLevel() throws SQLException {
        try (Connection conn = getConnection()) {
            SQLServerDatabaseMetaData dbmData = (SQLServerDatabaseMetaData) conn.getMetaData();
            int compatibilityLevel = dbmData.getDatabaseCompatibilityLevel();
            assertTrue(compatibilityLevel > 0);
        }
    }

    @Test
    @Tag(Constants.xAzureSQLDB)
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLMI)
    public void testDatabaseCompatibilityLevelWithQuotedCatalog() throws SQLException {
        String databaseName = "DBMetadata'Catalog" + uuid;
        TestUtils.dropDatabaseIfExists(databaseName, connectionString);

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE DATABASE " + AbstractSQLGenerator.escapeIdentifier(databaseName));
            conn.setCatalog(databaseName);

            SQLServerDatabaseMetaData dbmData = (SQLServerDatabaseMetaData) conn.getMetaData();
            assertTrue(dbmData.getDatabaseCompatibilityLevel() > 0);
        } finally {
            TestUtils.dropDatabaseIfExists(databaseName, connectionString);
        }
    }

    /**
     * Your password should not be in getURL method.
     * 
     * @throws SQLException
     */
    @Test
    public void testGetURL() throws SQLException {
        try (Connection conn = getConnection()) {
            DatabaseMetaData databaseMetaData = conn.getMetaData();
            String url = databaseMetaData.getURL();
            url = url.toLowerCase();
            assertFalse(url.contains("password"), TestResource.getResource("R_getURLContainsPwd"));
        } catch (Exception e) {
            fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
        }
    }

    /**
     * Test getUsername.
     * 
     * @throws SQLException
     */
    @Test
    public void testDBUserLogin() throws SQLException {
        String auth = TestUtils.getProperty(connectionString, "authentication");
        org.junit.Assume.assumeTrue(auth != null
                && (auth.equalsIgnoreCase("SqlPassword") || auth.equalsIgnoreCase("ActiveDirectoryPassword")));

        try (Connection conn = getConnection()) {
            DatabaseMetaData databaseMetaData = conn.getMetaData();
            String connectionString = getConnectionString();
            connectionString = connectionString.toLowerCase();

            int startIndex = 0;
            int endIndex = 0;

            if (connectionString.contains("username")) {
                startIndex = connectionString.indexOf("username=");
                endIndex = connectionString.indexOf(Constants.SEMI_COLON, startIndex);
                startIndex = startIndex + "username=".length();
            } else if (connectionString.contains("user")) {
                startIndex = connectionString.indexOf("user=");
                endIndex = connectionString.indexOf(Constants.SEMI_COLON, startIndex);
                startIndex = startIndex + "user=".length();
            }

            String userFromConnectionString = connectionString.substring(startIndex, endIndex);
            String userName = databaseMetaData.getUserName();

            assertNotNull(userName, TestResource.getResource("R_userNameNull"));
            assertTrue(userName.equalsIgnoreCase(userFromConnectionString),
                    TestResource.getResource("R_userNameNotMatch") + "userName: " + userName + "from connectio string: "
                            + userFromConnectionString);
        } catch (Exception e) {
            fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
        }
    }

    @Test
    @Tag(Constants.xAzureSQLDW)
    public void testImpersonateGetUserName() throws SQLException {
        String escapedNewUser = AbstractSQLGenerator.escapeIdentifier(newUserName);

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            String password = "password" + UUID.randomUUID();

            TestUtils.dropUserIfExists(newUserName, stmt);
            TestUtils.dropLoginIfExists(newUserName, stmt);

            // create new user and login
            try {
                stmt.execute("CREATE USER " + escapedNewUser + " WITH password='" + password + "'");
            } catch (SQLServerException e) {
                // handle failed cases when database is master
                if (e.getMessage().contains("contained database")) {
                    stmt.execute("CREATE LOGIN " + escapedNewUser + " WITH password='" + password + "'");
                    stmt.execute("CREATE USER " + escapedNewUser);
                }
            }

            DatabaseMetaData databaseMetaData = conn.getMetaData();
            try (CallableStatement asOtherUser = conn.prepareCall("EXECUTE AS USER = '" + newUserName + "'")) {
                asOtherUser.execute();
                assertTrue(newUserName.equalsIgnoreCase(databaseMetaData.getUserName()),
                        TestResource.getResource("R_userNameNotMatch"));
            } catch (Exception e) {
                fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
            }
        } finally {
            try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
                TestUtils.dropUserIfExists(newUserName, stmt);
                TestUtils.dropLoginIfExists(newUserName, stmt);
            }
        }
    }

    /**
     * Testing of {@link SQLServerDatabaseMetaData#getSchemas()}
     * 
     * @throws SQLException
     */
    @Test
    public void testDBSchema() throws SQLException {
        try (Connection conn = getConnection(); ResultSet rs = conn.getMetaData().getSchemas()) {

            MessageFormat form = new MessageFormat(TestResource.getResource("R_nameEmpty"));
            Object[] msgArgs = {"Schema"};
            while (rs.next()) {
                assertTrue(!StringUtils.isEmpty(rs.getString(1)), form.format(msgArgs));
            }
        } catch (Exception e) {
            fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
        }
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"schema%"})
    @Tag(Constants.xAzureSQLDB)
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLMI)
    public void testDBSchemasForQuotedCatalogName(String schemaPattern) throws SQLException {
        String testCatalog = "DBMetadata'Schemas" + uuid;
        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            String originalCatalog = conn.getCatalog();
            stmt.execute("CREATE DATABASE " + AbstractSQLGenerator.escapeIdentifier(testCatalog));
            conn.setCatalog(testCatalog);
            stmt.execute("CREATE SCHEMA schemaAlpha");
            stmt.execute("CREATE SCHEMA schemaBeta");
            stmt.execute("CREATE SCHEMA schemaExtra");
            conn.setCatalog(originalCatalog);

            Statement metadataStatement;
            try (ResultSet rs = conn.getMetaData().getSchemas(testCatalog, schemaPattern)) {
                metadataStatement = rs.getStatement();
                assertFalse(metadataStatement.isClosed());
                List<String> expectedSchemas = Arrays.asList("schemaAlpha", "schemaBeta");
                List<String> matchingSchemas = new ArrayList<>();
                while (rs.next()) {
                    assertEquals(testCatalog, rs.getString("TABLE_CATALOG"));
                    String schemaName = rs.getString("TABLE_SCHEM");
                    if (expectedSchemas.contains(schemaName)) {
                        matchingSchemas.add(schemaName);
                    }
                }
                assertEquals(expectedSchemas, matchingSchemas);
            }
            assertTrue(metadataStatement.isClosed());
            assertEquals(originalCatalog, conn.getCatalog());
        } finally {
            TestUtils.dropDatabaseIfExists(testCatalog, connectionString);
        }
    }

    /**
     * Tests that the catalog parameter containing - is escaped by
     * {@link SQLServerDatabaseMetaData#getSchemas(String catalog, String schemaPattern)}.
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testDBSchemasForDashedCatalogName() throws SQLException {
        UUID id = UUID.randomUUID();
        String testCatalog = "dash-catalog" + id;
        String testSchema = "some-schema" + id;

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            TestUtils.dropDatabaseIfExists(testCatalog, connectionString);
            stmt.execute(String.format("CREATE DATABASE [%s]", testCatalog));
            stmt.execute(String.format("USE [%s]", testCatalog));
            stmt.execute(String.format("CREATE SCHEMA [%s]", testSchema));

            try (ResultSet rs = conn.getMetaData().getSchemas(testCatalog, null)) {

                MessageFormat schemaEmptyFormat = new MessageFormat(TestResource.getResource("R_nameEmpty"));
                Object[] schemaMsgArgs = {"Schema"};

                boolean hasResults = false;
                boolean hasDashCatalogSchema = false;
                while (rs.next()) {
                    hasResults = true;
                    String schemaName = rs.getString(1);
                    assertTrue(!StringUtils.isEmpty(schemaName), schemaEmptyFormat.format(schemaMsgArgs));
                    String catalogName = rs.getString(2);
                    if (schemaName.equals(testSchema)) {
                        hasDashCatalogSchema = true;
                        assertEquals(catalogName, testCatalog);
                    } else {
                        assertNull(catalogName);
                    }
                }

                MessageFormat atLeastOneFoundFormat = new MessageFormat(TestResource.getResource("R_atLeastOneFound"));
                assertTrue(hasResults, atLeastOneFoundFormat.format(schemaMsgArgs));

                MessageFormat dashCatalogFormat = new MessageFormat(TestResource.getResource("R_atLeastOneFound"));
                assertTrue(hasDashCatalogSchema, dashCatalogFormat.format(new Object[] {testSchema}));
            }
        } catch (Exception e) {
            fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
        } finally {
            TestUtils.dropDatabaseIfExists(testCatalog, connectionString);
        }
    }

    /**
     * Tests that the catalog parameter containing - is escaped by
     * {@link SQLServerDatabaseMetaData#getSchemas(String catalog, String schemaPattern)}.
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testDBSchemasForDashedCatalogNameWithPattern() throws SQLException {
        UUID id = UUID.randomUUID();
        String testCatalog = "dash-catalog" + id;
        String testSchema = "some-schema" + id;

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            TestUtils.dropDatabaseIfExists(testCatalog, connectionString);
            stmt.execute(String.format("CREATE DATABASE [%s]", testCatalog));
            stmt.execute(String.format("USE [%s]", testCatalog));
            stmt.execute(String.format("CREATE SCHEMA [%s]", testSchema));

            try (ResultSet rs = conn.getMetaData().getSchemas(testCatalog, "some-%")) {

                MessageFormat schemaEmptyFormat = new MessageFormat(TestResource.getResource("R_nameEmpty"));
                Object[] schemaMsgArgs = {testSchema};
                Object[] catalogMsgArgs = {testCatalog};

                boolean hasResults = false;
                while (rs.next()) {
                    hasResults = true;
                    String schemaName = rs.getString(1);
                    String catalogName = rs.getString(2);
                    assertTrue(!StringUtils.isEmpty(schemaName), schemaEmptyFormat.format(schemaMsgArgs));
                    assertTrue(!StringUtils.isEmpty(catalogName), schemaEmptyFormat.format(catalogMsgArgs));
                    assertEquals(schemaName, schemaMsgArgs[0]);
                    assertEquals(catalogName, catalogMsgArgs[0]);
                }

                MessageFormat atLeastOneFoundFormat = new MessageFormat(TestResource.getResource("R_atLeastOneFound"));
                assertTrue(hasResults, atLeastOneFoundFormat.format(schemaMsgArgs));
            }
        } catch (Exception e) {
            fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
        } finally {
            TestUtils.dropDatabaseIfExists(testCatalog, connectionString);
        }
    }

    /**
     * Tests that the schemaPattern parameter containing _ and % are escaped by
     * {@link SQLServerDatabaseMetaData#getSchemas(String catalog, String schemaPattern)}.
     *
     * @throws SQLException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testDBSchemasForSchemaPatternWithWildcards() throws SQLException {
        UUID id = UUID.randomUUID();
        String testCatalog = "catalog" + id;
        String[] schemas = {"some_schema", "some%schema", "some[schema"};
        String[] schemaPatterns = {"some\\_schema", "some\\%schema", "some\\[schema"};

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            TestUtils.dropDatabaseIfExists(testCatalog, connectionString);
            stmt.execute(String.format("CREATE DATABASE [%s]", testCatalog));
            stmt.execute(String.format("USE [%s]", testCatalog));

            for (int i = 0; i < schemas.length; ++i) {
                stmt.execute(String.format("CREATE SCHEMA [%s]", schemas[i]));

                try (ResultSet rs = conn.getMetaData().getSchemas(testCatalog, schemaPatterns[i])) {

                    MessageFormat schemaEmptyFormat = new MessageFormat(TestResource.getResource("R_nameEmpty"));
                    Object[] schemaMsgArgs = {schemas[i]};
                    Object[] catalogMsgArgs = {testCatalog};

                    boolean hasResults = false;
                    while (rs.next()) {
                        hasResults = true;
                        String schemaName = rs.getString(1);
                        String catalogName = rs.getString(2);
                        assertTrue(!StringUtils.isEmpty(schemaName), schemaEmptyFormat.format(schemaMsgArgs));
                        assertTrue(!StringUtils.isEmpty(catalogName), schemaEmptyFormat.format(catalogMsgArgs));
                        assertEquals(schemaName, schemaMsgArgs[0]);
                        assertEquals(catalogName, catalogMsgArgs[0]);
                    }

                    MessageFormat atLeastOneFoundFormat = new MessageFormat(
                            TestResource.getResource("R_atLeastOneFound"));
                    assertTrue(hasResults, atLeastOneFoundFormat.format(schemaMsgArgs));
                }
            }
        } catch (Exception e) {
            fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
        } finally {
            TestUtils.dropDatabaseIfExists(testCatalog, connectionString);
        }
    }

    /**
     * Get All Tables.
     * 
     * @throws SQLException
     */
    @Test
    public void testDBTables() throws SQLException {

        try (Connection con = getConnection()) {
            DatabaseMetaData databaseMetaData = con.getMetaData();
            try (ResultSet rsCatalog = databaseMetaData.getCatalogs()) {
                Object[] msgArgs1 = {"catalog"};
                assertTrue(rsCatalog.next(),
                        (new MessageFormat(TestResource.getResource("R_atLeastOneFound"))).format(msgArgs1));

                String dbNameFromCatalog = rsCatalog.getString("TABLE_CAT");
                String[] types = {"TABLE"};
                Object[] msgArgs2 = {"Table"};
                String dbNameFromConnectionString = TestUtils.getProperty(connectionString, "databaseName");
                if (null == dbNameFromConnectionString || (null != dbNameFromConnectionString
                        && dbNameFromConnectionString.equals(dbNameFromCatalog))) {
                    try (ResultSet rs = databaseMetaData.getTables(dbNameFromCatalog, null, "%", types)) {
                        while (rs.next()) {
                            assertTrue(!StringUtils.isEmpty(rs.getString("TABLE_NAME")),
                                    (new MessageFormat(TestResource.getResource("R_nameEmpty"))).format(msgArgs2));
                        }
                    }
                } else {
                    // try to find the databaseName specified
                    while (rsCatalog.next()) {
                        dbNameFromCatalog = rsCatalog.getString("TABLE_CAT");
                        if (null != dbNameFromCatalog && !dbNameFromCatalog.isEmpty()
                                && dbNameFromConnectionString.equals(dbNameFromCatalog)) {
                            try (ResultSet rs = databaseMetaData.getTables(dbNameFromCatalog, null, "%", types)) {
                                while (rs.next()) {
                                    assertTrue(!StringUtils.isEmpty(rs.getString("TABLE_NAME")),
                                            (new MessageFormat(TestResource.getResource("R_nameEmpty")))
                                                    .format(msgArgs2));
                                }
                                return;
                            }
                        }
                    }

                    Object[] msgArgs3 = {dbNameFromConnectionString};
                    fail((new MessageFormat(TestResource.getResource("R_databaseNotFound"))).format(msgArgs3));
                }
            }
        }
    }

    /**
     * Testing DB Columns.
     * <p>
     * We can Improve this test scenario by following way.
     * <ul>
     * <li>Create table with appropriate column size, data types,auto increment, NULLABLE etc.
     * <li>Then get databasemetatadata.getColumns to see if there is any mismatch.
     * </ul>
     * 
     * @throws SQLException
     */
    @Test
    public void testGetDBColumn() throws SQLException {

        try (Connection conn = getConnection()) {
            DatabaseMetaData databaseMetaData = conn.getMetaData();

            String[] types = {"TABLE"};
            boolean tableFound = false;

            try (ResultSet rs = databaseMetaData.getTables(null, null, "%", types)) {
                if (rs.next()) {
                    do {
                        if (rs.getString("TABLE_NAME").equalsIgnoreCase(tableName)) {
                            tableFound = true;
                        }
                    } while (rs.next() && !tableFound);
                }

                if (!tableFound) {
                    MessageFormat form1 = new MessageFormat(TestResource.getResource("R_tableNotFound"));
                    Object[] msgArgs1 = {tableName};
                    fail(form1.format(msgArgs1));
                } else {
                    try (ResultSet rs1 = databaseMetaData.getColumns(null, null, tableName, "%")) {
                        testGetDBColumnInternal(rs1, databaseMetaData);
                    }

                    try (ResultSet rs1 = databaseMetaData.getColumns(null, null, tableName, "col\\_1")) {
                        testGetDBColumnInternal(rs1, databaseMetaData);
                    }

                    try (ResultSet rs1 = databaseMetaData.getColumns(null, null, tableName, "col\\%2")) {
                        testGetDBColumnInternal(rs1, databaseMetaData);
                    }

                    try (ResultSet rs1 = databaseMetaData.getColumns(null, null, tableName, "col\\[3")) {
                        testGetDBColumnInternal(rs1, databaseMetaData);
                    }
                }
            }
        } catch (Exception e) {
            fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
        }
    }

    private void testGetDBColumnInternal(ResultSet rs1, DatabaseMetaData databaseMetaData) throws SQLException {
        MessageFormat form2 = new MessageFormat(TestResource.getResource("R_nameEmpty"));
        Object[][] msgArgs2 = {{"Category"}, {"SCHEMA"}, {"Table"}, {"COLUMN"}, {"Data Type"}, {"Type"},
                {"Column Size"}, {"Nullable value"}, {"IS_NULLABLE"}, {"IS_AUTOINCREMENT"}};
        if (!rs1.next()) {
            fail(TestResource.getResource("R_resultSetEmpty"));
        } else {
            do {
                assertTrue(!StringUtils.isEmpty(rs1.getString("TABLE_CAT")), form2.format(msgArgs2[0]));
                assertTrue(!StringUtils.isEmpty(rs1.getString("TABLE_SCHEM")), form2.format(msgArgs2[1]));
                assertTrue(!StringUtils.isEmpty(rs1.getString("TABLE_NAME")), form2.format(msgArgs2[2]));
                assertTrue(!StringUtils.isEmpty(rs1.getString("COLUMN_NAME")), form2.format(msgArgs2[3]));
                assertTrue(!StringUtils.isEmpty(rs1.getString("DATA_TYPE")), form2.format(msgArgs2[4]));
                assertTrue(!StringUtils.isEmpty(rs1.getString("TYPE_NAME")), form2.format(msgArgs2[5]));
                assertTrue(!StringUtils.isEmpty(rs1.getString("COLUMN_SIZE")), form2.format(msgArgs2[6]));
                assertTrue(!StringUtils.isEmpty(rs1.getString("NULLABLE")), form2.format(msgArgs2[7])); // 11
                assertTrue(!StringUtils.isEmpty(rs1.getString("IS_NULLABLE")), form2.format(msgArgs2[8])); // 18
                assertTrue(!StringUtils.isEmpty(rs1.getString("IS_AUTOINCREMENT")), form2.format(msgArgs2[9])); // 22
            } while (rs1.next());
        }
    }

    /**
     * We can improve this test case by following manner:
     * <ul>
     * <li>We can check if PRIVILEGE is in between CRUD / REFERENCES / SELECT / INSERT etc.
     * <li>IS_GRANTABLE can have only 2 values YES / NO
     * </ul>
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    public void testGetColumnPrivileges() throws SQLException {

        try (Connection conn = getConnection()) {
            DatabaseMetaData databaseMetaData = conn.getMetaData();
            String[] types = {"TABLE"};
            boolean tableFound = false;

            try (ResultSet rs = databaseMetaData.getTables(null, null, "%", types)) {
                if (rs.next()) {
                    do {
                        if (rs.getString("TABLE_NAME").equalsIgnoreCase(tableName)) {
                            tableFound = true;
                        }
                    } while (rs.next() && !tableFound);
                }

                if (!tableFound) {
                    MessageFormat form1 = new MessageFormat(TestResource.getResource("R_tableNotFound"));
                    Object[] msgArgs1 = {tableName};
                    fail(form1.format(msgArgs1));
                } else {
                    try (ResultSet rs1 = databaseMetaData.getColumnPrivileges(null, null,
                            AbstractSQLGenerator.escapeIdentifier(tableName), "%")) {

                        MessageFormat form2 = new MessageFormat(TestResource.getResource("R_nameEmpty"));
                        Object[][] msgArgs2 = {{"Category"}, {"SCHEMA"}, {"Table"}, {"COLUMN"}, {"GRANTOR"},
                                {"GRANTEE"}, {"PRIVILEGE"}, {"IS_GRANTABLE"}};
                        while (rs1.next()) {
                            assertTrue(!StringUtils.isEmpty(rs1.getString("TABLE_CAT")), form2.format(msgArgs2[0]));
                            assertTrue(!StringUtils.isEmpty(rs1.getString("TABLE_SCHEM")), form2.format(msgArgs2[1]));
                            assertTrue(!StringUtils.isEmpty(rs1.getString("TABLE_NAME")), form2.format(msgArgs2[2]));
                            assertTrue(!StringUtils.isEmpty(rs1.getString("COLUMN_NAME")), form2.format(msgArgs2[3]));
                            assertTrue(!StringUtils.isEmpty(rs1.getString("GRANTOR")), form2.format(msgArgs2[4]));
                            assertTrue(!StringUtils.isEmpty(rs1.getString("GRANTEE")), form2.format(msgArgs2[5]));
                            assertTrue(!StringUtils.isEmpty(rs1.getString("PRIVILEGE")), form2.format(msgArgs2[6]));
                            assertTrue(!StringUtils.isEmpty(rs1.getString("IS_GRANTABLE")), form2.format(msgArgs2[7]));
                        }
                    }
                }
            }
        } catch (Exception e) {
            fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
        }
    }

    /**
     * Testing {@link SQLServerDatabaseMetaData#getFunctions(String, String, String)} with sending wrong catalog.
     * 
     * @throws SQLException
     */
    @Test
    public void testGetFunctionsWithWrongParams() throws SQLException {
        try (Connection conn = getConnection()) {
            conn.getMetaData().getFunctions("", null, "xp_%");
            fail(TestResource.getResource("R_noSchemaShouldFail"));
        } catch (SQLException e) {
            assert (e.getMessage().matches(TestUtils.formatErrorMsg("R_invalidArgument")));
        }
    }

    /**
     * Test {@link SQLServerDatabaseMetaData#getFunctions(String, String, String)}
     * 
     * @throws SQLException
     */
    @Test
    public void testGetFunctions() throws SQLException {
        try (Connection conn = getConnection(); ResultSet rs = conn.getMetaData().getFunctions(null, null, "xp_%")) {

            MessageFormat form = new MessageFormat(TestResource.getResource("R_nameNull"));
            Object[][] msgArgs = {{"FUNCTION_CAT"}, {"FUNCTION_SCHEM"}, {"FUNCTION_NAME"}, {"NUM_INPUT_PARAMS"},
                    {"NUM_OUTPUT_PARAMS"}, {"NUM_RESULT_SETS"}, {"FUNCTION_TYPE"}};
            while (rs.next()) {
                assertTrue(!StringUtils.isEmpty(rs.getString("FUNCTION_CAT")), form.format(msgArgs[0]));
                assertTrue(!StringUtils.isEmpty(rs.getString("FUNCTION_SCHEM")), form.format(msgArgs[1]));
                assertTrue(!StringUtils.isEmpty(rs.getString("FUNCTION_NAME")), form.format(msgArgs[2]));
                assertTrue(!StringUtils.isEmpty(rs.getString("NUM_INPUT_PARAMS")), form.format(msgArgs[3]));
                assertTrue(!StringUtils.isEmpty(rs.getString("NUM_OUTPUT_PARAMS")), form.format(msgArgs[4]));
                assertTrue(!StringUtils.isEmpty(rs.getString("NUM_RESULT_SETS")), form.format(msgArgs[5]));
                assertTrue(!StringUtils.isEmpty(rs.getString("FUNCTION_TYPE")), form.format(msgArgs[6]));
            }
        } catch (Exception e) {
            fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
        }
    }

    /**
     * 
     * @throws SQLException
     */
    @Test
    public void testGetFunctionColumns() throws SQLException {
        try (Connection conn = getConnection()) {

            DatabaseMetaData databaseMetaData = conn.getMetaData();
            boolean functionFound = false;

            try (ResultSet rsFunctions = databaseMetaData.getFunctions(null, null, "%")) {
                if (rsFunctions.next()) {
                    do {
                        if (rsFunctions.getString("FUNCTION_NAME").equalsIgnoreCase(functionName)) {
                            functionFound = true;
                        }
                    } while (rsFunctions.next() && !functionFound);
                }

                if (!functionFound) {
                    try (ResultSet rs = databaseMetaData.getFunctionColumns(null, null,
                            AbstractSQLGenerator.escapeIdentifier(functionName), "%")) {

                        MessageFormat form2 = new MessageFormat(TestResource.getResource("R_nameNull"));
                        Object[][] msgArgs2 = {{"FUNCTION_CAT"}, {"FUNCTION_SCHEM"}, {"FUNCTION_NAME"}, {"COLUMN_NAME"},
                                {"COLUMN_TYPE"}, {"DATA_TYPE"}, {"TYPE_NAME"}, {"NULLABLE"}, {"IS_NULLABLE"}};
                        while (rs.next()) {
                            assertTrue(!StringUtils.isEmpty(rs.getString("FUNCTION_CAT")), form2.format(msgArgs2[0]));
                            assertTrue(!StringUtils.isEmpty(rs.getString("FUNCTION_SCHEM")), form2.format(msgArgs2[1]));
                            assertTrue(!StringUtils.isEmpty(rs.getString("FUNCTION_NAME")), form2.format(msgArgs2[2]));
                            assertTrue(!StringUtils.isEmpty(rs.getString("COLUMN_NAME")), form2.format(msgArgs2[3]));
                            assertTrue(!StringUtils.isEmpty(rs.getString("COLUMN_TYPE")), form2.format(msgArgs2[4]));
                            assertTrue(!StringUtils.isEmpty(rs.getString("DATA_TYPE")), form2.format(msgArgs2[5]));
                            assertTrue(!StringUtils.isEmpty(rs.getString("TYPE_NAME")), form2.format(msgArgs2[6]));
                            assertTrue(!StringUtils.isEmpty(rs.getString("NULLABLE")), form2.format(msgArgs2[7])); // 12
                            assertTrue(!StringUtils.isEmpty(rs.getString("IS_NULLABLE")), form2.format(msgArgs2[8])); // 19
                        }
                    }
                }
            }
        } catch (Exception e) {
            fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
        }
    }

    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testPreparedStatementMetadataCaching() throws SQLException {
        try (Connection connection = getConnection()) {

            DatabaseMetaData databaseMetaData = connection.getMetaData();
            String[] types = {"TABLE"};

            Statement stmtNullCatalog;
            Statement stmtMasterCatalog;

            try (ResultSet rs = databaseMetaData.getTables(null, null, "%", types)) {
                stmtNullCatalog = rs.getStatement();
            }
            try (ResultSet rs = databaseMetaData.getTables(null, null, "%", types)) {
                assertSame(stmtNullCatalog, rs.getStatement());
                rs.getStatement().close();
            }
            try (ResultSet rs = databaseMetaData.getTables(null, null, "%", types)) {
                assertNotSame(stmtNullCatalog, rs.getStatement());
                stmtNullCatalog = rs.getStatement();
            }
            try (ResultSet rs = databaseMetaData.getTables(null, null, "%", types)) {
                assertSame(stmtNullCatalog, rs.getStatement());
            }
            try (ResultSet rs = databaseMetaData.getTables("master", null, "%", types)) {
                stmtMasterCatalog = rs.getStatement();
            }
            try (ResultSet rs = databaseMetaData.getTables("master", null, "%", types)) {
                assertSame(stmtMasterCatalog, rs.getStatement());
                rs.getStatement().close();
            }
            try (ResultSet rs = databaseMetaData.getTables("master", null, "%", types)) {
                assertNotSame(stmtMasterCatalog, rs.getStatement());
                stmtMasterCatalog = rs.getStatement();
            }
            try (ResultSet rs = databaseMetaData.getTables("master", null, "%", types)) {
                assertSame(stmtMasterCatalog, rs.getStatement());
            }
            try (ResultSet rs = databaseMetaData.getTables(null, null, "%", types)) {
                assertSame(stmtNullCatalog, rs.getStatement());
                rs.getStatement().close();
            }
            try (ResultSet rs = databaseMetaData.getTables("master", null, "%", types)) {
                assertSame(stmtMasterCatalog, rs.getStatement());
                rs.getStatement().close();
            }
        }
    }

    @Test
    @Tag(Constants.xAzureSQLDW)
    public void testGetMaxConnections() throws SQLException {
        try (Statement stmt = connection.createStatement(); ResultSet rs = stmt
                .executeQuery("select maximum from sys.configurations where name = 'user connections'")) {
            assert (null != rs);
            rs.next();

            DatabaseMetaData databaseMetaData = connection.getMetaData();
            int maxConn = databaseMetaData.getMaxConnections();

            assertEquals(maxConn, rs.getInt(1));
        } catch (SQLException e) {
            fail(e.getMessage());
        }
    }

    @Test
    public void testGetColumns() throws SQLException {
        try (Connection conn = getConnection();) {
            DatabaseMetaData databaseMetaData = conn.getMetaData();

            getColumnsDWColumns = new LinkedHashMap<>();
            getColumnsDWColumns.put(1, "TABLE_CAT");
            getColumnsDWColumns.put(2, "TABLE_SCHEM");
            getColumnsDWColumns.put(3, "TABLE_NAME");
            getColumnsDWColumns.put(4, "COLUMN_NAME");
            getColumnsDWColumns.put(5, "DATA_TYPE");
            getColumnsDWColumns.put(6, "TYPE_NAME");
            getColumnsDWColumns.put(7, "COLUMN_SIZE");
            getColumnsDWColumns.put(8, "BUFFER_LENGTH");
            getColumnsDWColumns.put(9, "DECIMAL_DIGITS");
            getColumnsDWColumns.put(10, "NUM_PREC_RADIX");
            getColumnsDWColumns.put(11, "NULLABLE");
            getColumnsDWColumns.put(12, "REMARKS");
            getColumnsDWColumns.put(13, "COLUMN_DEF");
            getColumnsDWColumns.put(14, "SQL_DATA_TYPE");
            getColumnsDWColumns.put(15, "SQL_DATETIME_SUB");
            getColumnsDWColumns.put(16, "CHAR_OCTET_LENGTH");
            getColumnsDWColumns.put(17, "ORDINAL_POSITION");
            getColumnsDWColumns.put(18, "IS_NULLABLE");
            getColumnsDWColumns.put(-1, "SCOPE_CATALOG");
            getColumnsDWColumns.put(-2, "SCOPE_SCHEMA");
            getColumnsDWColumns.put(-3, "SCOPE_TABLE");
            getColumnsDWColumns.put(29, "SOURCE_DATA_TYPE");
            getColumnsDWColumns.put(22, "IS_AUTOINCREMENT");
            getColumnsDWColumns.put(21, "IS_GENERATEDCOLUMN");
            getColumnsDWColumns.put(19, "SS_IS_SPARSE");
            getColumnsDWColumns.put(20, "SS_IS_COLUMN_SET");
            getColumnsDWColumns.put(23, "SS_UDT_CATALOG_NAME");
            getColumnsDWColumns.put(24, "SS_UDT_SCHEMA_NAME");
            getColumnsDWColumns.put(25, "SS_UDT_ASSEMBLY_TYPE_NAME");
            getColumnsDWColumns.put(26, "SS_XML_SCHEMACOLLECTION_CATALOG_NAME");
            getColumnsDWColumns.put(27, "SS_XML_SCHEMACOLLECTION_SCHEMA_NAME");
            getColumnsDWColumns.put(28, "SS_XML_SCHEMACOLLECTION_NAME");

            Map<String, Object> firstRow = new HashMap<String, Object>();
            String dbName = ds.getDatabaseName();
            if (null == dbName) {
                firstRow.put("TABLE_CAT", "master");
            } else {
                firstRow.put("TABLE_CAT", ds.getDatabaseName());
            }
            firstRow.put("TABLE_SCHEM", "dbo");
            firstRow.put("TABLE_NAME", tableName);
            firstRow.put("COLUMN_NAME", "col_1");
            firstRow.put("DATA_TYPE", 4);
            firstRow.put("TYPE_NAME", "int");
            firstRow.put("COLUMN_SIZE", 10);
            firstRow.put("BUFFER_LENGTH", 4);
            firstRow.put("DECIMAL_DIGITS", 0);
            firstRow.put("NUM_PREC_RADIX", 10);
            firstRow.put("NULLABLE", 0);
            firstRow.put("REMARKS", null);
            firstRow.put("COLUMN_DEF", null);
            firstRow.put("SQL_DATA_TYPE", 4);
            firstRow.put("SQL_DATETIME_SUB", null);
            firstRow.put("CHAR_OCTET_LENGTH", null);
            firstRow.put("ORDINAL_POSITION", 1);
            firstRow.put("IS_NULLABLE", "NO");
            firstRow.put("SCOPE_CATALOG", null);
            firstRow.put("SCOPE_SCHEMA", null);
            firstRow.put("SCOPE_TABLE", null);
            firstRow.put("SOURCE_DATA_TYPE", 56);
            firstRow.put("IS_AUTOINCREMENT", "NO");
            firstRow.put("IS_GENERATEDCOLUMN", "NO");
            firstRow.put("SS_IS_SPARSE", 0);
            firstRow.put("SS_IS_COLUMN_SET", 0);
            firstRow.put("SS_UDT_CATALOG_NAME", null);
            firstRow.put("SS_UDT_SCHEMA_NAME", null);
            firstRow.put("SS_UDT_ASSEMBLY_TYPE_NAME", null);
            firstRow.put("SS_XML_SCHEMACOLLECTION_CATALOG_NAME", null);
            firstRow.put("SS_XML_SCHEMACOLLECTION_SCHEMA_NAME", null);
            firstRow.put("SS_XML_SCHEMACOLLECTION_NAME", null);

            try (ResultSet resultSet = databaseMetaData.getColumns(null, null, tableName, "%");) {
                ResultSetMetaData rsmd = resultSet.getMetaData();
                int rowCount = 0;
                while (resultSet.next()) {
                    for (int i = 1; i < rsmd.getColumnCount(); i++) {
                        String columnName = rsmd.getColumnName(i);
                        Object value = resultSet.getObject(columnName);
                        if (0 == rowCount) {
                            int expectedType = rsmd.getColumnType(i);
                            if (null != firstRow.get(columnName)
                                    && (Types.VARCHAR == expectedType || Types.NVARCHAR == expectedType)) {
                                assertEquals(firstRow.get(columnName).toString().toLowerCase(),
                                        resultSet.getString(columnName).toLowerCase());
                            } else if (null != firstRow.get(columnName) && (Types.TINYINT == expectedType
                                    || Types.SMALLINT == expectedType || Types.INTEGER == expectedType)) {
                                assertEquals(firstRow.get(columnName), resultSet.getInt(columnName));
                            } else {
                                assertEquals(firstRow.get(columnName), value);
                            }
                        }
                        assertEquals(getColumnsDWColumns.values().toArray()[i - 1], columnName);
                    }
                    rowCount++;
                }
                assertEquals(3, rowCount);
            }
        }
    }

    /**
     * Comprehensive coverage test for {@link SQLServerDatabaseMetaData#getIndexInfo(String, String, String, boolean,
     * boolean)} in Azure DW mode.
     * 
     * This test creates a test table with both unique and non-unique indexes, 
     * then calls getIndexInfo with various parameters.
     * 
     * @throws Exception
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testGetIndexInfoAzureDWComprehensiveCoverage() throws Exception {

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {

            // Use reflection to simulate Azure DW connection
            Field f1 = SQLServerConnection.class.getDeclaredField("isAzureDW");
            f1.setAccessible(true);
            f1.set(conn, true);

            // Set isAzure to true as well since some code paths check both
            Field f2 = SQLServerConnection.class.getDeclaredField("isAzure");
            f2.setAccessible(true);
            f2.set(conn, true);

            String testTable = "azureDWTestTable" + uuid;
            String testSchema = "test_schema" + uuid;

            // Create test schema first
            String escapedSchema = AbstractSQLGenerator.escapeIdentifier(testSchema);
            String escapedTable = AbstractSQLGenerator.escapeIdentifier(testTable);

            stmt.executeUpdate("IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '" + testSchema + "') " +
                    "EXEC('CREATE SCHEMA " + escapedSchema + "')");

            // Create test table with various types of indexes to trigger different code paths
            stmt.execute("CREATE TABLE " + escapedSchema + "." + escapedTable + " (" +
                    "id INT PRIMARY KEY, " +
                    "email NVARCHAR(100), " +
                    "name NVARCHAR(50), " +
                    "data NVARCHAR(100))");

            // Create both unique and non-unique indexes
            stmt.execute("CREATE UNIQUE INDEX idx_" + testTable + "_email ON " + escapedSchema + "." + escapedTable
                    + " (email)");
            stmt.execute(
                    "CREATE INDEX idx_" + testTable + "_name ON " + escapedSchema + "." + escapedTable + " (name)");

            try {
                DatabaseMetaData dbMetadata = conn.getMetaData();
                String catalog = conn.getCatalog();

                // Test 1: Normal execution path with unique=false, approximate=false
                // This covers(LinkedHashMap setup and main execution)
                try (ResultSet rs = dbMetadata.getIndexInfo(catalog, testSchema, testTable, false, false)) {
                    assertNotNull(rs, "ResultSet should not be null");

                    // Verify column structure matches getIndexInfoDWColumns mapping
                    ResultSetMetaData rsmd = rs.getMetaData();
                    assertEquals(13, rsmd.getColumnCount(),
                            "Should have 13 columns as defined in getIndexInfoDWColumns");

                    // Verify column order matches the LinkedHashMap setup
                    assertEquals("TABLE_CAT", rsmd.getColumnName(1));
                    assertEquals("TABLE_SCHEM", rsmd.getColumnName(2));
                    assertEquals("TABLE_NAME", rsmd.getColumnName(3));
                    assertEquals("NON_UNIQUE", rsmd.getColumnName(4));
                    assertEquals("INDEX_QUALIFIER", rsmd.getColumnName(5));
                    assertEquals("INDEX_NAME", rsmd.getColumnName(6));
                    assertEquals("TYPE", rsmd.getColumnName(7));
                    assertEquals("ORDINAL_POSITION", rsmd.getColumnName(8));
                    assertEquals("COLUMN_NAME", rsmd.getColumnName(9));
                    assertEquals("ASC_OR_DESC", rsmd.getColumnName(10));
                    assertEquals("CARDINALITY", rsmd.getColumnName(11));
                    assertEquals("PAGES", rsmd.getColumnName(12));
                    assertEquals("FILTER_CONDITION", rsmd.getColumnName(13));

                    boolean hasResults = false;
                    boolean hasUniqueIndex = false;
                    boolean hasNonUniqueIndex = false;

                    while (rs.next()) {
                        hasResults = true;

                        // Verify data integrity from both sp_statistics and sys.indexes UNION ALL
                        String tableCat = rs.getString("TABLE_CAT");
                        String tableSchem = rs.getString("TABLE_SCHEM");
                        String tableName = rs.getString("TABLE_NAME");
                        int nonUnique = rs.getInt("NON_UNIQUE");

                        assertNotNull(tableCat, "TABLE_CAT should not be null");
                        assertEquals(testSchema, tableSchem, "TABLE_SCHEM should match");
                        assertEquals(testTable, tableName, "TABLE_NAME should match");

                        // Track index types
                        if (nonUnique == 0) {
                            hasUniqueIndex = true;
                        } else {
                            hasNonUniqueIndex = true;
                        }
                    }

                    assertTrue(hasResults, "Should have index results");
                    assertTrue(hasUniqueIndex, "Should have unique indexes");
                    assertTrue(hasNonUniqueIndex, "Should have non-unique indexes");
                }

                // Test 2: unique=true parameter (tests arguments[4] = "Y")
                try (ResultSet rs = dbMetadata.getIndexInfo(catalog, testSchema, testTable, true, false)) {
                    assertNotNull(rs, "ResultSet should not be null for unique=true");

                    // All returned indexes should be unique when unique=true
                    while (rs.next()) {
                        int nonUnique = rs.getInt("NON_UNIQUE");
                        assertEquals(0, nonUnique, "All indexes should be unique when unique=true");
                    }
                }

                // Test 3: approximate=true parameter (tests arguments[5] = "Q")
                try (ResultSet rs = dbMetadata.getIndexInfo(catalog, testSchema, testTable, false, true)) {
                    assertNotNull(rs, "ResultSet should not be null for approximate=true");
                    // Should still return valid results with approximate statistics
                }

                // Test 4: Empty result set scenario
                String nonExistentTable = "NonExistentTable" + uuid;
                try (ResultSet rs = dbMetadata.getIndexInfo(catalog, testSchema, nonExistentTable, false, false)) {
                    assertNotNull(rs, "ResultSet should not be null even for non-existent table");

                    // Verify structure is correct even for empty results
                    ResultSetMetaData rsmd = rs.getMetaData();
                    assertEquals(13, rsmd.getColumnCount(), "Should have 13 columns even for empty result");

                    // Should trigger generateAzureDWEmptyRS path
                    assertFalse(rs.next(), "Should have no results for non-existent table");
                }

                // Test 5: Verify type mapping
                try (ResultSet rs = dbMetadata.getIndexInfo(catalog, testSchema, testTable, false, false)) {
                    if (rs.next()) {
                        // Verify that the type mapping from getIndexInfoTypesDWColumns is applied correctly
                        ResultSetMetaData rsmd = rs.getMetaData();

                        int columnCount = rsmd.getColumnCount();
                        assertEquals(13, columnCount, "Should have 13 columns as defined");

                        // These should match the JDBC type constants defined in
                        // getIndexInfoTypesDWColumns
                        // TABLE_CAT, TABLE_SCHEM, TABLE_NAME should be NVARCHAR
                        // NON_UNIQUE, TYPE, ORDINAL_POSITION should be SMALLINT
                        // ASC_OR_DESC, FILTER_CONDITION should be VARCHAR
                        // CARDINALITY, PAGES should be INTEGER

                        assertTrue(rsmd.getColumnTypeName(1).equalsIgnoreCase("nvarchar"), 
                                "TABLE_CAT should be NVARCHAR type");
                        assertTrue(rsmd.getColumnTypeName(2).equalsIgnoreCase("nvarchar"), 
                                "TABLE_SCHEM should be NVARCHAR type");
                        assertTrue(rsmd.getColumnTypeName(3).equalsIgnoreCase("nvarchar"), 
                                "TABLE_NAME should be NVARCHAR type");  
                        assertTrue(rsmd.getColumnTypeName(4).equalsIgnoreCase("int"),
                                "NON_UNIQUE should be INT type");
                        assertTrue(rsmd.getColumnTypeName(5).equalsIgnoreCase("nvarchar"), 
                                "INDEX_QUALIFIER should be NVARCHAR type");
                        assertTrue(rsmd.getColumnTypeName(6).equalsIgnoreCase("nvarchar"), 
                                "INDEX_NAME should be NVARCHAR type");
                        assertTrue(rsmd.getColumnTypeName(7).equalsIgnoreCase("smallint"),
                                "TYPE should be SMALLINT type");
                        assertTrue(rsmd.getColumnTypeName(8).equalsIgnoreCase("smallint"),
                                "ORDINAL_POSITION should be SMALLINT type");
                        assertTrue(rsmd.getColumnTypeName(9).equalsIgnoreCase("nvarchar"), 
                                "COLUMN_NAME should be NVARCHAR type");
                        assertTrue(rsmd.getColumnTypeName(10).equalsIgnoreCase("varchar"), 
                                "ASC_OR_DESC should be VARCHAR type");
                        assertTrue(rsmd.getColumnTypeName(11).equalsIgnoreCase("int"),
                                "CARDINALITY should be INTEGER type");
                        assertTrue(rsmd.getColumnTypeName(12).equalsIgnoreCase("int"),
                                "PAGES should be INTEGER type");    
                        assertTrue(rsmd.getColumnTypeName(13).equalsIgnoreCase("varchar"),
                                "FILTER_CONDITION should be VARCHAR type");
                        
                    }
                }

            } catch (SQLException e) {
                // Fallback scenario
                // If sp_statistics fails, should fall back to INDEX_INFO_QUERY_DW
                // This is harder to test directly, but we can verify the fallback query would work

                try (PreparedStatement fallbackStmt = conn.prepareStatement(
                        "SELECT db_name() AS TABLE_CAT, " +
                                "sch.name AS TABLE_SCHEM, " +
                                "t.name AS TABLE_NAME, " +
                                "CASE WHEN i.is_unique = 1 THEN 0 ELSE 1 END AS NON_UNIQUE, " +
                                "t.name AS INDEX_QUALIFIER, " +
                                "i.name AS INDEX_NAME, " +
                                "i.type AS TYPE, " +
                                "ic.key_ordinal AS ORDINAL_POSITION, " +
                                "c.name AS COLUMN_NAME, " +
                                "CASE WHEN ic.is_descending_key = 1 THEN 'D' ELSE 'A' END AS ASC_OR_DESC, " +
                                "NULL AS CARDINALITY, " +
                                "NULL AS PAGES, " +
                                "NULL AS FILTER_CONDITION " +
                                "FROM sys.indexes i " +
                                "INNER JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id " +
                                "INNER JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id " +
                                "INNER JOIN sys.tables t ON i.object_id = t.object_id " +
                                "INNER JOIN sys.schemas sch ON t.schema_id = sch.schema_id " +
                                "WHERE t.name = ? AND sch.name = ? " +
                                "ORDER BY NON_UNIQUE, TYPE, INDEX_NAME, ORDINAL_POSITION")) {

                    fallbackStmt.setString(1, testTable);
                    fallbackStmt.setString(2, testSchema);

                    try (ResultSet fallbackRs = fallbackStmt.executeQuery()) {
                        assertNotNull(fallbackRs, "Fallback query should work");
                        // This validates that the fallback path (INDEX_INFO_QUERY_DW) is syntactically correct
                    }
                }
            }

            finally {
                // Clean up
                TestUtils.dropTableIfExists(escapedSchema + "." + escapedTable, stmt);
                TestUtils.dropSchemaIfExists(escapedSchema, stmt);
            }
        }
    }

    /**
     * This test escapeIDName() where the default case is hit.
     * We will create a table and then call getColumns with patterns that trigger
     * the default case in escapeIDName which is passed to functions like
     * sp_columns or sp_tables.
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testEscapeIDNameDefaultCase() throws SQLException {

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {

            // Test escaping characters that fall into the default case
            String testTable = "testEscapeTable" + uuid.substring(0, 8);
            String escapedTable = AbstractSQLGenerator.escapeIdentifier(testTable);

            stmt.execute("CREATE TABLE " + escapedTable + " (id INT, name NVARCHAR(50))");

            try {
                DatabaseMetaData dbMetadata = conn.getMetaData();

                // Test with various escape sequences that should hit the default case
                // These are characters that when escaped (\x) should result in \x being output
                String[] testPatterns = {
                        "test\\atable", // \a -> \a (default case)
                        "test\\btable", // \b -> \b (default case)
                        "test\\ctable", // \c -> \c (default case)
                        "test\\dtable", // \d -> \d (default case)
                        "test\\etable" // \e -> \e (default case)
                };

                for (String pattern : testPatterns) {
                    // This will internally call escapeIDName
                    try (ResultSet rs = dbMetadata.getColumns(null, null, pattern, null)) {
                        // We don't expect to find matches, but this exercises the escape logic
                        assertFalse(rs.next(), "Should not find table with escaped pattern: " + pattern);
                    }
                }

            } finally {
                // Clean up
                TestUtils.dropTableIfExists(escapedTable, stmt);
            }
        }
    }

    /**
     * Test getColumns() for Azure DW
     * This covers the Azure DW specific column metadata initialization
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testGetColumnsAzureDW() throws Exception {

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {

            // Use reflection to simulate Azure DW connection
            Field f1 = SQLServerConnection.class.getDeclaredField("isAzureDW");
            f1.setAccessible(true);
            f1.set(conn, true);

            // Also set isAzure to prevent lazy initialization from overwriting isAzureDW
            Field f2 = SQLServerConnection.class.getDeclaredField("isAzure");
            f2.setAccessible(true);
            f2.set(conn, true);

            String shortUuid = uuid.substring(0, 8);
            String testTable = "azureDWColTest" + shortUuid;
            String testSchema = "test_schema" + shortUuid;
            String escapedSchema = AbstractSQLGenerator.escapeIdentifier(testSchema);
            String escapedTable = AbstractSQLGenerator.escapeIdentifier(testTable);

            // Create test schema and table
            stmt.executeUpdate("IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '" + testSchema + "') " +
                    "EXEC('CREATE SCHEMA " + escapedSchema + "')");

            stmt.execute("CREATE TABLE " + escapedSchema + "." + escapedTable + " (" +
                    "id INT NOT NULL, " +
                    "name NVARCHAR(100), " +
                    "value DECIMAL(10,2))");

            try {
                DatabaseMetaData dbMetadata = conn.getMetaData();

                // This call will execute the Azure DW specific code path
                try (ResultSet rs = dbMetadata.getColumns(conn.getCatalog(), testSchema, testTable, null)) {
                    assertTrue(rs.next(), "Should find at least one column");

                    // Verify the column metadata structure for Azure DW
                    ResultSetMetaData rsmd = rs.getMetaData();
                    assertTrue(rsmd.getColumnCount() >= 18, "Should have at least 18 standard columns");

                    // Verify some key column names that are set up
                    boolean foundTableCat = false;
                    boolean foundTableSchem = false;
                    boolean foundTableName = false;
                    boolean foundColumnName = false;

                    for (int i = 1; i <= rsmd.getColumnCount(); i++) {
                        String colName = rsmd.getColumnName(i);
                        if ("TABLE_CAT".equals(colName))
                            foundTableCat = true;
                        if ("TABLE_SCHEM".equals(colName))
                            foundTableSchem = true;
                        if ("TABLE_NAME".equals(colName))
                            foundTableName = true;
                        if ("COLUMN_NAME".equals(colName))
                            foundColumnName = true;
                    }

                    assertTrue(foundTableCat, "Should find TABLE_CAT column");
                    assertTrue(foundTableSchem, "Should find TABLE_SCHEM column");
                    assertTrue(foundTableName, "Should find TABLE_NAME column");
                    assertTrue(foundColumnName, "Should find COLUMN_NAME column");
                }

            } finally {
                // Clean up
                TestUtils.dropTableIfExists(escapedSchema + "." + escapedTable, stmt);
                TestUtils.dropSchemaIfExists(escapedSchema, stmt);
            }
        }
    }

    /**
     * This tests the handling of empty catalog parameter in getFunctionColumns
     * catalog cannot be empty in sql server and it should throw invalid argument exception
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testGetFunctionColumnsEmptyCatalog() throws SQLException {
        try (Connection conn = getConnection()) {
            DatabaseMetaData dbMetadata = conn.getMetaData();

            // Test with empty string catalog - should throw exception
            try {
                dbMetadata.getFunctionColumns("", null, null, null);
                fail("Should have thrown SQLServerException for empty catalog");
            } catch (SQLServerException e) {
                assertTrue(e.getMessage().contains("The argument catalog is not valid."),
                        "Exception should mention catalog parameter");
            }

            // Test with null catalog - should work fine
            try (ResultSet rs = dbMetadata.getFunctionColumns(null, null, 
                "non_existent_func%", null)) {

                assertNotNull(rs, "ResultSet should not be null");
                // We don't expect results, but no exception should be thrown
            }
        }
    }

    /**
     * Test executeSPFkeys for Azure DW (getCrossReference)
     * This tests the Azure DW foreign key handling via getCrossReference
     */
    @Test
    @Tag(Constants.xSQLv11)
    @Tag(Constants.xSQLv12)
    @Tag(Constants.xSQLv14)
    @Tag(Constants.xSQLv15)
    @Tag(Constants.xSQLv16)
    @Tag(Constants.xAzureSQLDB)
    @Tag(Constants.xAzureSQLMI)
    @Tag(Constants.CodeCov)
    public void testGetCrossReferenceAzureDW() throws Exception {

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {

            // Use reflection to simulate Azure DW connection
            Field f1 = SQLServerConnection.class.getDeclaredField("isAzureDW");
            f1.setAccessible(true);
            f1.set(conn, true);

            // Also set isAzure to prevent lazy initialization from overwriting isAzureDW
            Field f2 = SQLServerConnection.class.getDeclaredField("isAzure");
            f2.setAccessible(true);
            f2.set(conn, true);

            String shortUuid = uuid.substring(0, 8);
            String primaryTable = "azureDWPrimaryTest" + shortUuid;
            String foreignTable = "azureDWForeignTest" + shortUuid;
            String testSchema = "test_schema" + shortUuid;
            String escapedSchema = AbstractSQLGenerator.escapeIdentifier(testSchema);
            String escapedPrimaryTable = AbstractSQLGenerator.escapeIdentifier(primaryTable);
            String escapedForeignTable = AbstractSQLGenerator.escapeIdentifier(foreignTable);

            // Create test schema and tables
            stmt.executeUpdate("IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '" + testSchema + "') " +
                    "EXEC('CREATE SCHEMA " + escapedSchema + "')");

            stmt.execute("CREATE TABLE " + escapedSchema + "." + escapedPrimaryTable + " (" +
                    "id INT PRIMARY KEY, " +
                    "name NVARCHAR(100))");

            stmt.execute("CREATE TABLE " + escapedSchema + "." + escapedForeignTable + " (" +
                    "id INT, " +
                    "parent_id INT, " +
                    "data NVARCHAR(100))");

            try {
                DatabaseMetaData dbMetadata = conn.getMetaData();
                String catalog = conn.getCatalog();

                // This call will execute the Azure DW specific code path in executeSPFkeys
                // Azure DW does not support foreign keys, so this should return an empty resultset
                try (ResultSet rs = dbMetadata.getCrossReference(catalog, testSchema, primaryTable,
                        catalog, testSchema, foreignTable)) {
                    assertNotNull(rs, "ResultSet should not be null");

                    // Verify the result set has the correct metadata structure for foreign keys
                    ResultSetMetaData rsmd = rs.getMetaData();
                    assertEquals(14, rsmd.getColumnCount(), "Should have exactly 14 columns for foreign key metadata");

                    // Verify column names match the expected foreign key metadata structure
                    String[] expectedColumnNames = {
                            "PKTABLE_CAT", "PKTABLE_SCHEM", "PKTABLE_NAME", "PKCOLUMN_NAME",
                            "FKTABLE_CAT", "FKTABLE_SCHEM", "FKTABLE_NAME", "FKCOLUMN_NAME",
                            "KEY_SEQ", "UPDATE_RULE", "DELETE_RULE", "FK_NAME", "PK_NAME", "DEFERRABILITY"
                    };

                    for (int i = 1; i <= rsmd.getColumnCount(); i++) {
                        assertEquals(expectedColumnNames[i - 1], rsmd.getColumnName(i),
                                "Column " + i + " name should match");
                    }

                    // Azure DW should return empty result set since it doesn't support foreign keys
                    assertFalse(rs.next(), "Azure DW should return empty result set for foreign keys");
                }

                // Also test getImportedKeys which calls the same code path
                try (ResultSet rs = dbMetadata.getImportedKeys(catalog, testSchema, foreignTable)) {
                    assertNotNull(rs, "ResultSet should not be null");
                    assertFalse(rs.next(), "Azure DW should return empty result set for imported keys");
                }

                // Also test getExportedKeys which calls the same code path
                try (ResultSet rs = dbMetadata.getExportedKeys(catalog, testSchema, primaryTable)) {
                    assertNotNull(rs, "ResultSet should not be null");
                    assertFalse(rs.next(), "Azure DW should return empty result set for exported keys");
                }

            } finally {
                // Clean up created tables and schema
                TestUtils.dropTableWithSchemaIfExists(escapedSchema + "." + escapedForeignTable, stmt);
                TestUtils.dropTableWithSchemaIfExists(escapedSchema + "." + escapedPrimaryTable, stmt);
                TestUtils.dropSchemaIfExists(escapedSchema, stmt);
            }
        }
    }

    /**
     * Test column count mismatch in Azure DW. This tests the validation 
     * that ensures getColumnsDWColumns and getTypesDWColumns have the same 
     * size and triggers the IllegalArgumentException
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testGetColumnsAzureDWColumnCountMismatch() throws Exception {

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            
            // Use reflection to simulate Azure DW connection
            Field f1 = SQLServerConnection.class.getDeclaredField("isAzureDW");
            f1.setAccessible(true);
            f1.set(conn, true);

            Field f2 = SQLServerConnection.class.getDeclaredField("isAzure");
            f2.setAccessible(true);
            f2.set(conn, true);

            // Get access to the private fields to manipulate them
            DatabaseMetaData dbMetadata = conn.getMetaData();
            Field getColumnsDWColumnsField = SQLServerDatabaseMetaData.class.getDeclaredField("getColumnsDWColumns");
            getColumnsDWColumnsField.setAccessible(true);

            Field getTypesDWColumnsField = SQLServerDatabaseMetaData.class.getDeclaredField("getTypesDWColumns");
            getTypesDWColumnsField.setAccessible(true);

            // Create mismatched column maps to trigger the validation error
            LinkedHashMap<Integer, String> testColumnsDW = new LinkedHashMap<>();
            testColumnsDW.put(1, "TABLE_CAT");
            testColumnsDW.put(2, "TABLE_SCHEM");

            LinkedHashMap<Integer, String> testTypesDW = new LinkedHashMap<>();
            testTypesDW.put(1, "NVARCHAR");
            testTypesDW.put(2, "NVARCHAR");
            testTypesDW.put(3, "NVARCHAR"); // Extra entry to cause mismatch

            // Set the mismatched maps
            getColumnsDWColumnsField.set(dbMetadata, testColumnsDW);
            getTypesDWColumnsField.set(dbMetadata, testTypesDW);

            String shortUuid = uuid.substring(0, 8);
            String testTable = "mismatchTest" + shortUuid;
            String escapedTable = AbstractSQLGenerator.escapeIdentifier(testTable);

            stmt.execute("CREATE TABLE " + escapedTable + " (id INT)");

            try {
                // This should trigger the IllegalArgumentException
                dbMetadata.getColumns(conn.getCatalog(), null, testTable, null);
                fail("Should have thrown IllegalArgumentException for column count mismatch");

            } catch (IllegalArgumentException e) {
                assertTrue(e.getMessage().contains("Number of provided columns 2 does not match the column data types definition 3."),
                        "Exception should mention column count mismatch");
            } finally {
                TestUtils.dropTableIfExists(escapedTable, stmt);
            }
        }
    }

    /**
     * This tests the path where no rows are returned from sp_columns_100
     * for Azure DW, triggering the empty result set generation logic.
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testGetColumnsAzureDWEmptyResultSet() throws Exception {
        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            // Use reflection to simulate Azure DW connection
            Field f1 = SQLServerConnection.class.getDeclaredField("isAzureDW");
            f1.setAccessible(true);
            f1.set(conn, true);

            Field f2 = SQLServerConnection.class.getDeclaredField("isAzure");
            f2.setAccessible(true);
            f2.set(conn, true);

            DatabaseMetaData dbMetadata = conn.getMetaData();

            // Query for a non-existent table to trigger empty result set
            String nonExistentTable = "NonExistentTable" + System.currentTimeMillis();

            try (ResultSet rs = dbMetadata.getColumns(conn.getCatalog(), "dbo", nonExistentTable, null)) {
                assertNotNull(rs, "ResultSet should not be null even for non-existent table");

                // Verify metadata structure is correct even with empty result
                ResultSetMetaData rsmd = rs.getMetaData();
                assertTrue(rsmd.getColumnCount() >= 18, "Should have standard column metadata even when empty");

                // Should return no rows for non-existent table
                assertFalse(rs.next(), "Should have no rows for non-existent table");
            }
        }
    }

    @Test
    @Tag(Constants.xSQLv11)
    @Tag(Constants.xSQLv12)
    @Tag(Constants.xSQLv14)
    @Tag(Constants.xSQLv15)
    @Tag(Constants.xSQLv16)
    @Tag(Constants.xAzureSQLDB)
    @Tag(Constants.xAzureSQLMI)
    public void testGetImportedKeysDW() throws SQLException {
        // To get the actual DW database name.
        SQLServerDataSource ds = new SQLServerDataSource();
        updateDataSource(connectionString, ds);
        try (Connection conn = getConnection();) {
            DatabaseMetaData databaseMetaData = conn.getMetaData();

            getImportedKeysDWColumns = new LinkedHashMap<>();
            getImportedKeysDWColumns.put(1, "PKTABLE_CAT");
            getImportedKeysDWColumns.put(2, "PKTABLE_SCHEM");
            getImportedKeysDWColumns.put(3, "PKTABLE_NAME");
            getImportedKeysDWColumns.put(4, "PKCOLUMN_NAME");
            getImportedKeysDWColumns.put(5, "FKTABLE_CAT");
            getImportedKeysDWColumns.put(6, "FKTABLE_SCHEM");
            getImportedKeysDWColumns.put(7, "FKTABLE_NAME");
            getImportedKeysDWColumns.put(8, "FKCOLUMN_NAME");
            getImportedKeysDWColumns.put(9, "KEY_SEQ");
            getImportedKeysDWColumns.put(10, "UPDATE_RULE");
            getImportedKeysDWColumns.put(11, "DELETE_RULE");
            getImportedKeysDWColumns.put(12, "FK_NAME");
            getImportedKeysDWColumns.put(13, "PK_NAME");
            getImportedKeysDWColumns.put(14, "DEFERRABILITY");

            try (ResultSet resultSet = databaseMetaData.getImportedKeys(ds.getDatabaseName(), null, tableName);) {
                assertFalse(resultSet.next());
                ResultSetMetaData rsmd = resultSet.getMetaData();
                // Verify metadata
                for (int i = 1; i < getImportedKeysDWColumns.size(); i++) {
                    assertEquals(getImportedKeysDWColumns.get(i), rsmd.getColumnName(i));
                }

            }
        }
    }

    /**
     * Validates the metadata data types defined by JDBC spec.
     * Refer to <a href="https://docs.oracle.com/javase/8/docs/api/java/sql/DatabaseMetaData.html#getColumns-java.lang.String-java.lang.String-java.lang.String-java.lang.String-">DatabaseMetadata getColumns() specs</a>
     * 
     * @throws SQLException
     */
    @Test
    public void testValidateColumnMetadata() throws SQLException {
        Map<String, Class<?>> getColumnMetaDataClass = new LinkedHashMap<>();

        getColumnMetaDataClass.put(TABLE_CAT, String.class);
        getColumnMetaDataClass.put(TABLE_SCHEM, String.class);
        getColumnMetaDataClass.put(TABLE_NAME, String.class);
        getColumnMetaDataClass.put(COLUMN_NAME, String.class);
        getColumnMetaDataClass.put(DATA_TYPE, Integer.class);
        getColumnMetaDataClass.put(TYPE_NAME, String.class);
        getColumnMetaDataClass.put(COLUMN_SIZE, Integer.class);
        getColumnMetaDataClass.put(BUFFER_LENGTH, Integer.class); // Not used
        getColumnMetaDataClass.put(DECIMAL_DIGITS, Integer.class);
        getColumnMetaDataClass.put(NUM_PREC_RADIX, Integer.class);
        getColumnMetaDataClass.put(NULLABLE, Integer.class);
        getColumnMetaDataClass.put(REMARKS, String.class);
        getColumnMetaDataClass.put(COLUMN_DEF, String.class);
        getColumnMetaDataClass.put(SQL_DATA_TYPE, Integer.class);
        getColumnMetaDataClass.put(SQL_DATETIME_SUB, Integer.class);
        getColumnMetaDataClass.put(CHAR_OCTET_LENGTH, Integer.class);
        getColumnMetaDataClass.put(ORDINAL_POSITION, Integer.class);
        getColumnMetaDataClass.put(IS_NULLABLE, String.class);
        getColumnMetaDataClass.put(SCOPE_CATALOG, String.class);
        getColumnMetaDataClass.put(SCOPE_SCHEMA, String.class);
        getColumnMetaDataClass.put(SCOPE_TABLE, String.class);
        getColumnMetaDataClass.put(SOURCE_DATA_TYPE, Short.class);
        getColumnMetaDataClass.put(IS_AUTOINCREMENT, String.class);
        getColumnMetaDataClass.put(IS_GENERATEDCOLUMN, String.class);
        getColumnMetaDataClass.put(SS_IS_SPARSE, Short.class);
        getColumnMetaDataClass.put(SS_IS_COLUMN_SET, Short.class);
        getColumnMetaDataClass.put(SS_UDT_CATALOG_NAME, String.class);
        getColumnMetaDataClass.put(SS_UDT_SCHEMA_NAME, String.class);
        getColumnMetaDataClass.put(SS_UDT_ASSEMBLY_TYPE_NAME, String.class);
        getColumnMetaDataClass.put(SS_XML_SCHEMACOLLECTION_CATALOG_NAME, String.class);
        getColumnMetaDataClass.put(SS_XML_SCHEMACOLLECTION_SCHEMA_NAME, String.class);
        getColumnMetaDataClass.put(SS_XML_SCHEMACOLLECTION_NAME, String.class);

        try (Connection conn = getConnection()) {
            ResultSetMetaData metadata = conn.getMetaData().getColumns(null, null, tableName, null).getMetaData();

            // Ensure that there is an expected class for every column in the metadata result set
            assertEquals(metadata.getColumnCount(), getColumnMetaDataClass.size());

            for (int i = 1; i < metadata.getColumnCount(); i++) {
                String columnLabel = metadata.getColumnLabel(i);
                String columnClassName = metadata.getColumnClassName(i);
                Class<?> expectedClass = getColumnMetaDataClass.get(columnLabel);

                // Ensure the metadata column is in the metadata column class map
                if (expectedClass == null) {
                    MessageFormat form1 = new MessageFormat(TestResource.getResource("R_objectNullOrEmpty"));
                    Object[] msgArgs1 = {"expected metadata column class for column " + columnLabel};
                    fail(form1.format(msgArgs1));
                }

                // Ensure the actual and expected column metadata types match
                if (!columnClassName.equals(expectedClass.getName())) {
                    MessageFormat form1 = new MessageFormat(
                            TestResource.getResource("R_expectedClassDoesNotMatchActualClass"));
                    Object[] msgArgs1 = {expectedClass.getName(), columnClassName, columnLabel};
                    fail(form1.format(msgArgs1));
                }
            }
        }
    }

    @Test
    @Tag(Constants.xAzureSQLDW)
    public void shouldEscapeSchemaName() throws SQLException {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE SCHEMA " + schema);
            stmt.execute("CREATE TABLE " + tableNameWithSchema + " (id UNIQUEIDENTIFIER, name NVARCHAR(400));");
            stmt.execute("CREATE PROCEDURE " + sprocWithSchema + "(@id UNIQUEIDENTIFIER, @name VARCHAR(400)) AS "
                    + "BEGIN SET TRANSACTION ISOLATION LEVEL SERIALIZABLE BEGIN TRANSACTION UPDATE "
                    + tableNameWithSchema + " SET name = @name WHERE id = @id COMMIT END");
        }

        try (Connection con = getConnection()) {
            DatabaseMetaData md = con.getMetaData();
            try (ResultSet procedures = md.getProcedures(null, escapedSchema, "updateresource")) {
                if (!procedures.next()) {
                    fail("Escaped schema pattern did not succeed. No results found.");
                }
            }

            try (ResultSet columns = md.getProcedureColumns(null, escapedSchema, "updateresource", null)) {
                if (!columns.next()) {
                    fail("Escaped schema pattern did not succeed. No results found.");
                }
            }
        }

        try (Statement stmt = connection.createStatement()) {
            TestUtils.dropTableWithSchemaIfExists(tableNameWithSchema, stmt);
            TestUtils.dropProcedureWithSchemaIfExists(sprocWithSchema, stmt);
            TestUtils.dropSchemaIfExists(schema, stmt);
        }
    }

    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testGetSchemasWithAndWithoutCatalog() throws SQLException {
        UUID id = UUID.randomUUID();
        String dbName = "GetSchemas" + id;
        String schemaName = "TestSchema" + id;
        String[] constSchemas = {
            "dbo", "guest", "INFORMATION_SCHEMA", "sys", "db_owner", "db_accessadmin",
            "db_securityadmin", "db_ddladmin", "db_backupoperator", "db_datareader",
            "db_datawriter", "db_denydatareader", "db_denydatawriter"
        };

        try (Connection connection = getConnection();
            Statement stmt = connection.createStatement()) {
            TestUtils.dropDatabaseIfExists(dbName, connectionString);
            stmt.execute(String.format("CREATE DATABASE [%s]", dbName));
            stmt.execute(String.format("USE [%s]", dbName));
            stmt.execute(String.format("CREATE SCHEMA [%s]", schemaName));

            ResultSet rs = connection.getMetaData().getSchemas(dbName, null );
            while (rs.next()) {
                String schema = rs.getString("TABLE_SCHEM");
                String catalog = rs.getString("TABLE_CATALOG");

                // When catalog is specified, all results should have non-null catalog
                assertNotNull(catalog, "TABLE_CATALOG should not be null for schema '" + schema + "' when catalog is specified");
            }

            rs = connection.getMetaData().getSchemas(null, null);
            while (rs.next()) {
                String schema = rs.getString("TABLE_SCHEM");
                String catalog = rs.getString("TABLE_CATALOG");

                if (catalog == null) {
                    assertTrue(
                        Arrays.asList(constSchemas).contains(schema),
                        "Unexpected schema with null catalog: " + schema
                    );
                }
            }
        } finally {
            TestUtils.dropDatabaseIfExists(dbName, connectionString);
        }
    }

    /**
     * Test for issue #2863: DatabaseMetaData getSchemas returns only one "dbo" schema with a null TABLE_CATALOG
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testGetSchemasReturnsCorrectCatalogForDbo() throws SQLException {
        UUID id = UUID.randomUUID();
        String testDb1 = "TestDb1_" + id;
        String testDb2 = "TestDb2_" + id;

        try (Connection connection = getConnection(); Statement stmt = connection.createStatement()) {
            TestUtils.dropDatabaseIfExists(testDb1, connectionString);
            TestUtils.dropDatabaseIfExists(testDb2, connectionString);
            
            stmt.execute(String.format("CREATE DATABASE [%s]", testDb1));
            stmt.execute(String.format("CREATE DATABASE [%s]", testDb2));

            try (ResultSet rs = connection.getMetaData().getSchemas(null, "dbo")) {
                while (rs.next()) {
                    String schemaName = rs.getString("TABLE_SCHEM");
                    String catalogName = rs.getString("TABLE_CATALOG");
                    
                    // Issue #2863: TABLE_CATALOG should not be null for dbo schema
                    assertNotNull(catalogName, 
                        "TABLE_CATALOG should not be null for schema: " + schemaName);
                }
            }

        } finally {
            TestUtils.dropDatabaseIfExists(testDb1, connectionString);
            TestUtils.dropDatabaseIfExists(testDb2, connectionString);
        }
    }

    /**
     * Validates that when a non-null catalog is specified, TABLE_CATALOG matches the specified catalog
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testGetSchemasWithSpecificCatalogForConstSchema() throws SQLException {
        UUID id = UUID.randomUUID();
        String testDb = "TestDbConst_" + id;

        try (Connection connection = getConnection(); Statement stmt = connection.createStatement()) {
            TestUtils.dropDatabaseIfExists(testDb, connectionString);
            
            stmt.execute(String.format("CREATE DATABASE [%s]", testDb));
            stmt.execute(String.format("USE [%s]", testDb));

            // Test with specific catalog for dbo (const schema)
            try (ResultSet rs = connection.getMetaData().getSchemas(testDb, "dbo")) {
                boolean foundDbo = false;
                while (rs.next()) {
                    String schemaName = rs.getString("TABLE_SCHEM");
                    String catalogName = rs.getString("TABLE_CATALOG");
                    
                    if ("dbo".equals(schemaName)) {
                        foundDbo = true;
                        assertNotNull(catalogName, 
                            "TABLE_CATALOG should not be null for const schema 'dbo' with specific catalog");
                        assertEquals(testDb, catalogName,
                            "TABLE_CATALOG should match specified catalog for const schema 'dbo'");
                    }
                }
                assertTrue(foundDbo, "dbo schema should be found in specified catalog");
            }

        } finally {
            TestUtils.dropDatabaseIfExists(testDb, connectionString);
        }
    }

    /**
     * Tests sys, INFORMATION_SCHEMA, guest, and db_owner schemas
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testGetSchemasForOtherConstSchemas() throws SQLException {
        UUID id = UUID.randomUUID();
        String testDb = "TestDbOtherConst_" + id;
        String[] otherConstSchemas = {"sys", "INFORMATION_SCHEMA", "guest", "db_owner"};

        try (Connection connection = getConnection(); Statement stmt = connection.createStatement()) {
            TestUtils.dropDatabaseIfExists(testDb, connectionString);
            
            stmt.execute(String.format("CREATE DATABASE [%s]", testDb));
            stmt.execute(String.format("USE [%s]", testDb));

            for (String schemaName : otherConstSchemas) {
                try (ResultSet rs = connection.getMetaData().getSchemas(null, schemaName)) {
                    boolean foundSchema = false;
                    while (rs.next()) {
                        String returnedSchemaName = rs.getString("TABLE_SCHEM");
                        String catalogName = rs.getString("TABLE_CATALOG");
                        
                        if (schemaName.equals(returnedSchemaName)) {
                            foundSchema = true;
                            assertNotNull(catalogName, 
                                "TABLE_CATALOG should not be null for const schema: " + schemaName);
                            assertEquals(testDb, catalogName,
                                "TABLE_CATALOG should match current database for const schema: " + schemaName);
                        }
                    }
                    assertTrue(foundSchema, "Const schema '" + schemaName + "' should be found");
                }
            }

        } finally {
            TestUtils.dropDatabaseIfExists(testDb, connectionString);
        }
    }

    /**
     * Validates that custom user-created schemas also return correct TABLE_CATALOG
     * 
     * @throws SQLException
     */
    @Test
    @Tag(Constants.xAzureSQLDW)
    @Tag(Constants.xAzureSQLDB)
    public void testGetSchemasWithCatalogForCustomSchema() throws SQLException {
        UUID id = UUID.randomUUID();
        String testDb = "TestDbCustom_" + id;
        String customSchema = "CustomSchema_" + id;

        try (Connection connection = getConnection(); Statement stmt = connection.createStatement()) {
            TestUtils.dropDatabaseIfExists(testDb, connectionString);
            
            stmt.execute(String.format("CREATE DATABASE [%s]", testDb));
            stmt.execute(String.format("USE [%s]", testDb));
            stmt.execute(String.format("CREATE SCHEMA [%s]", customSchema));

            // Test with specific catalog and custom schema
            try (ResultSet rs = connection.getMetaData().getSchemas(testDb, customSchema)) {
                boolean foundCustomSchema = false;
                while (rs.next()) {
                    String schemaName = rs.getString("TABLE_SCHEM");
                    String catalogName = rs.getString("TABLE_CATALOG");
                    
                    if (customSchema.equals(schemaName)) {
                        foundCustomSchema = true;
                        // Custom schema with specified catalog should have non-null TABLE_CATALOG
                        assertNotNull(catalogName, 
                            "TABLE_CATALOG should not be null for custom schema: " + customSchema);
                        assertEquals(testDb, catalogName,
                            "TABLE_CATALOG should match specified catalog for custom schema");
                    }
                }
                assertTrue(foundCustomSchema, "Custom schema should be found in specified catalog");
            }

            // Test with null catalog and custom schema
            try (ResultSet rs = connection.getMetaData().getSchemas(null, customSchema)) {
                boolean foundCustomSchema = false;
                while (rs.next()) {
                    String schemaName = rs.getString("TABLE_SCHEM");
                    String catalogName = rs.getString("TABLE_CATALOG");
                    
                    if (customSchema.equals(schemaName)) {
                        foundCustomSchema = true;
                        // Custom schema should have non-null TABLE_CATALOG even with null catalog parameter
                        assertNotNull(catalogName, 
                            "TABLE_CATALOG should not be null for custom schema with null catalog parameter");
                        assertEquals(testDb, catalogName,
                            "TABLE_CATALOG should match current database for custom schema");
                    }
                }
                assertTrue(foundCustomSchema, "Custom schema should be found with null catalog parameter");
            }

        } finally {
            TestUtils.dropDatabaseIfExists(testDb, connectionString);
        }
    }

    /**
     * Test for JSON column metadata
     * 
     * @throws SQLException
     */
    @Test
    @vectorJsonTest
    @Tag(Constants.JSONTest)
    public void testJSONMetaData() throws SQLException {
        String jsonTableName = RandomUtil.getIdentifier("try_SQLJSON_Table");

        try (Statement stmt = connection.createStatement()) {
            String sql = "create table " + AbstractSQLGenerator.escapeIdentifier(jsonTableName)
                    + " (c1 JSON null);";
            stmt.execute(sql);

            String query = "SELECT * FROM " + AbstractSQLGenerator.escapeIdentifier(jsonTableName);
            try (Statement statement = connection.createStatement();
                    ResultSet resultSet = statement.executeQuery(query)) {

                ResultSetMetaData metaData = resultSet.getMetaData();
                int columnCount = metaData.getColumnCount();
                assertEquals(1, columnCount, "Column count should be 1");

                String columnName = metaData.getColumnName(1);
                assertEquals("c1", columnName, "Column name should be 'c1'");

                String columnType = metaData.getColumnTypeName(1);
                assertTrue("JSON".equalsIgnoreCase(columnType), "Column type should be 'JSON'");

                int columnTypeInt = metaData.getColumnType(1);
                assertEquals(microsoft.sql.Types.JSON, columnTypeInt, "Column type should be microsoft.sql.Types.JSON");

                int columnDisplaySize = metaData.getColumnDisplaySize(1);
                assertTrue(columnDisplaySize > 0, "Column display size should be greater than 0");

                String columnClassName = metaData.getColumnClassName(1);
                assertEquals(Object.class.getName(), columnClassName, "Column class name should be 'java.lang.Object'");
            }
        } finally {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + AbstractSQLGenerator.escapeIdentifier(jsonTableName));
            }
        }
    }

    /**
     * Validates that all SQL Server data type columns are present in {@code DatabaseMetaData.getColumns()}.
     * 
     * This test creates a table with various SQL Server-specific data types and verifies that
     * all columns are returned by the {@code getColumns()} method.
     * 
     * Note: The {@code SQL_DATA_TYPE} column contains the native SQL Server type code, which
     * differs from the JDBC {@code DATA_TYPE} values. The JDBC driver maps these to
     * {@code microsoft.sql.Types} constants for driver-specific types.
     * 
     * @throws SQLException if a database access error occurs
     */
    @Test
    public void testGetColumnsDataTypesMapping() throws SQLException {
        String dataTypesTableName = RandomUtil.getIdentifier("DataTypesMappingTable");
        try (Connection conn = getConnection(); 
                Statement stmt = conn.createStatement()) {

            String createTableSQL = "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(dataTypesTableName) + " (" + 
                    "col_datetimeoffset   DATETIMEOFFSET(7), " +
                    "col_datetime         DATETIME, " +
                    "col_smalldatetime    SMALLDATETIME, " +
                    "col_money            MONEY, " +
                    "col_smallmoney       SMALLMONEY, " +
                    "col_guid             UNIQUEIDENTIFIER, " +
                    "col_sql_variant      SQL_VARIANT, " +
                    "col_geometry         GEOMETRY, " +
                    "col_geography        GEOGRAPHY " +
                    ")";
            
            stmt.execute(createTableSQL);

            DatabaseMetaData databaseMetaData = conn.getMetaData();
            assertNotNull(databaseMetaData, "DatabaseMetaData should not be null");

            // Expected column names from the CREATE TABLE statement
            Set<String> expectedColumns = new LinkedHashSet<>();
            expectedColumns.add("col_datetimeoffset");
            expectedColumns.add("col_datetime");
            expectedColumns.add("col_smalldatetime");
            expectedColumns.add("col_money");
            expectedColumns.add("col_smallmoney");
            expectedColumns.add("col_guid");
            expectedColumns.add("col_sql_variant");
            expectedColumns.add("col_geometry");
            expectedColumns.add("col_geography");

            Set<String> foundColumns = new HashSet<>();

            try (ResultSet resultSet = databaseMetaData.getColumns(null, null, 
                                        dataTypesTableName, "%")) {

                while (resultSet.next()) {
                    String columnName = resultSet.getString("COLUMN_NAME");
                    String typeName = resultSet.getString("TYPE_NAME");
                    
                    // SQL_DATA_TYPE contains native SQL Server type codes which differ from JDBC DATA_TYPE values.
                    // The JDBC driver maps these to microsoft.sql.Types constants for driver-specific types.
                    // int sqlDataType = resultSet.getInt("SQL_DATA_TYPE");
                    // System.out.println("Column: " + columnName + ", TYPE_NAME: " + typeName + ", SQL_DATA_TYPE: " + sqlDataType);

                    foundColumns.add(columnName);
                }
            }

            // Verify that all expected columns are present
            assertEquals(expectedColumns.size(), foundColumns.size(),
                    "Number of columns found does not match expected");

            for (String expectedColumn : expectedColumns) {
                assertTrue(foundColumns.contains(expectedColumn),
                        "Column '" + expectedColumn + "' should be present in getColumns() result");
            }
        } finally {
            try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
                TestUtils.dropTableIfExists(dataTypesTableName, stmt);
            }
        }
    }

    /**
     * Validates that JSON and VECTOR columns are present in {@code DatabaseMetaData.getColumns()}.
     * 
     * The {@code getColumns()} method internally calls the {@code sp_columns} system stored procedure
     * to retrieve column metadata. JSON and VECTOR types are supported via {@code sp_columns_170},
     * which is available in SQL Server 2025 and later. In earlier versions or unsupported environments,
     * the driver falls back to {@code sp_columns_100}, which returns {@code null} for these types.
     * 
     * Note: The {@code DATA_TYPE} value returned by the JDBC driver may differ from the SQL Server
     * native type code. To retrieve the actual SQL Server data type, access the {@code SQL_DATA_TYPE}
     * column from the result set.
     * 
     * @throws SQLException if a database access error occurs
     */
    @Test
    @vectorJsonTest
    @Tag(Constants.xAzureSQLDB)
    public void testGetColumnsMappingJsonAndVector() throws SQLException {
        String dataTypesTableName = RandomUtil.getIdentifier("JsonVectorMappingTable");
        try (Connection conn = getConnection(); 
                Statement stmt = conn.createStatement()) {

            String createTableSQL = "CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(dataTypesTableName) + " (" + 
                    "col_json           JSON, " +
                    "col_vector         VECTOR(3) " +
                    ")";
            
            stmt.execute(createTableSQL);

            DatabaseMetaData databaseMetaData = conn.getMetaData();
            assertNotNull(databaseMetaData, "DatabaseMetaData should not be null");

            boolean jsonColumnFound = false;
            boolean vectorColumnFound = false;

            try (ResultSet resultSet = databaseMetaData.getColumns(null, null, 
                                        dataTypesTableName, "%")) {

                while (resultSet.next()) {
                    String columnName = resultSet.getString("COLUMN_NAME");
                    
                    if ("col_json".equals(columnName)) {
                        jsonColumnFound = true;
                    } else if ("col_vector".equals(columnName)) {
                        vectorColumnFound = true;
                    }
                }
            }

            // Verify that both columns are present in the result set
            assertTrue(jsonColumnFound, "JSON column 'col_json' should be present in getColumns() result");
            assertTrue(vectorColumnFound, "VECTOR column 'col_vector' should be present in getColumns() result");

        } finally {
            try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
                TestUtils.dropTableIfExists(dataTypesTableName, stmt);
            }
        }
    }

    /**
     * Verifies that {@code getColumns()} probes {@code sp_columns_170} at most once per connection.
     * <p>
     * {@code sp_columns_170} only exists on SQL Server 2025 and later. On earlier servers the driver used to attempt
     * the procedure on every call, producing one failed server request per table. The outcome is now cached on the
     * connection, so the fallback to {@code sp_columns_100} is logged at most once regardless of how many times
     * {@code getColumns()} is called.
     * 
     * @throws SQLException
     *         if a database access error occurs
     */
    @Test
    public void testGetColumnsProbesSpColumns170OnlyOnce() throws SQLException {
        java.util.logging.Logger metaDataLogger = java.util.logging.Logger
                .getLogger("com.microsoft.sqlserver.jdbc.internals.DatabaseMetaData");
        java.util.logging.Level originalLevel = metaDataLogger.getLevel();
        java.util.concurrent.atomic.AtomicInteger procedureNotFoundCount = new java.util.concurrent.atomic.AtomicInteger();

        java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override
            public void publish(java.util.logging.LogRecord record) {
                String message = record.getMessage();
                /*
                 * Only count the fallback caused by the procedure being absent. Other failures deliberately leave the
                 * cached state alone, so they are allowed to be retried and must not fail this test.
                 */
                if (null != message && message.contains("sp_columns_170 failed, falling back")
                        && message.contains("procedure not found: true")) {
                    procedureNotFoundCount.incrementAndGet();
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };

        metaDataLogger.addHandler(handler);
        metaDataLogger.setLevel(java.util.logging.Level.FINER);

        try (Connection conn = getConnection()) {
            SQLServerConnection sqlServerConnection = (SQLServerConnection) conn;
            DatabaseMetaData databaseMetaData = conn.getMetaData();

            int callCount = 5;
            for (int i = 0; i < callCount; i++) {
                try (ResultSet rs = databaseMetaData.getColumns(null, null, tableName, "%")) {
                    assertNotNull(rs, "getColumns() should return a result set");
                    while (rs.next()) {
                        assertNotNull(rs.getString(COLUMN_NAME), "COLUMN_NAME should not be null");
                    }
                }
            }

            assertTrue(procedureNotFoundCount.get() <= 1,
                    "sp_columns_170 should be probed at most once per connection, but the driver fell back "
                            + procedureNotFoundCount.get() + " times across " + callCount + " getColumns() calls");

            Boolean supported = getSpColumns170Supported(sqlServerConnection);
            if (procedureNotFoundCount.get() == 1) {
                assertEquals(Boolean.FALSE, supported,
                        "sp_columns_170 should be cached as unsupported once the server reports it is missing");
            } else {
                assertEquals(Boolean.TRUE, supported,
                        "sp_columns_170 should be cached as supported when the probe succeeds");
            }
        }  finally {
            metaDataLogger.removeHandler(handler);
            metaDataLogger.setLevel(originalLevel);
        }
    }

    /**
     * Verifies that the cached {@code sp_columns_170} state is scoped to a single connection and starts out
     * undetermined on a brand new connection.
     * 
     * @throws SQLException
     *         if a database access error occurs
     */
    @Test
    public void testSpColumns170SupportIsPerConnection() throws SQLException {
        try (Connection conn = getConnection()) {
            SQLServerConnection sqlServerConnection = (SQLServerConnection) conn;

            assertNull(getSpColumns170Supported(sqlServerConnection),
                    "sp_columns_170 support should be undetermined before the first getColumns() call");

            try (ResultSet rs = conn.getMetaData().getColumns(null, null, tableName, "%")) {
                while (rs.next()) {
                    // drain the result set
                }
            }

            Boolean supported = getSpColumns170Supported(sqlServerConnection);
            assertNotNull(supported, "sp_columns_170 support should be cached after the first getColumns() call");

            // A separate connection must start from an undetermined state.
            try (Connection otherConn = getConnection()) {
                assertNull(getSpColumns170Supported((SQLServerConnection) otherConn),
                        "sp_columns_170 support should not leak across connections");
            }
        }
    }

    /**
     * Verifies that once {@code sp_columns_170} is known to be missing, {@code getColumns()} goes straight to
     * {@code sp_columns_100} without attempting the newer procedure again.
     * <p>
     * This is the behaviour that removes the repeated failing server request on servers older than SQL Server 2025.
     * The cached state is seeded directly so the scenario can be reproduced on any server version.
     * 
     * @throws SQLException
     *         if a database access error occurs
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testGetColumnsSkipsSpColumns170WhenCachedUnsupported() throws SQLException {
        java.util.logging.Logger metaDataLogger = java.util.logging.Logger
                .getLogger("com.microsoft.sqlserver.jdbc.internals.DatabaseMetaData");
        java.util.logging.Level originalLevel = metaDataLogger.getLevel();
        java.util.concurrent.atomic.AtomicInteger ran170 = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger ran100 = new java.util.concurrent.atomic.AtomicInteger();

        java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override
            public void publish(java.util.logging.LogRecord record) {
                String message = record.getMessage();
                if (null == message) {
                    return;
                }
                if (message.contains("Successfully executed sp_columns_170")) {
                    ran170.incrementAndGet();
                } else if (message.contains("Successfully executed sp_columns_100")) {
                    ran100.incrementAndGet();
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };

        metaDataLogger.addHandler(handler);
        metaDataLogger.setLevel(java.util.logging.Level.FINER);

        try (Connection conn = getConnection()) {
            SQLServerConnection sqlServerConnection = (SQLServerConnection) conn;

            // Seed the cached state as if the server had already reported that sp_columns_170 does not exist.
            setSpColumns170Supported(sqlServerConnection, Boolean.FALSE);

            DatabaseMetaData databaseMetaData = conn.getMetaData();

            int callCount = 3;
            int rowCount = 0;
            for (int i = 0; i < callCount; i++) {
                try (ResultSet rs = databaseMetaData.getColumns(null, null, tableName, "%")) {
                    assertNotNull(rs, "getColumns() should return a result set");
                    rowCount = 0;
                    while (rs.next()) {
                        assertNotNull(rs.getString(COLUMN_NAME), "COLUMN_NAME should not be null");
                        rowCount++;
                    }
                }
            }

            assertTrue(rowCount > 0, "getColumns() should still return column metadata using sp_columns_100");
            assertEquals(0, ran170.get(),
                    "sp_columns_170 must not be attempted once it is known to be unsupported on the connection");
            assertEquals(callCount, ran100.get(),
                    "every getColumns() call should go directly to sp_columns_100");
            assertEquals(Boolean.FALSE, getSpColumns170Supported(sqlServerConnection),
                    "the cached sp_columns_170 state should remain unsupported");
        } finally {
            metaDataLogger.removeHandler(handler);
            metaDataLogger.setLevel(originalLevel);
        }
    }

    /**
     * Verifies the Azure DW code path also honours the cached {@code sp_columns_170} state and falls through to
     * {@code sp_columns_100}.
     * <p>
     * The connection is made to look like Azure DW through reflection, matching the approach used by the other Azure
     * DW tests in this class.
     * 
     * @throws Exception
     *         if a database access or reflection error occurs
     */
    @Test
    @Tag(Constants.CodeCov)
    public void testGetColumnsAzureDWSkipsSpColumns170WhenCachedUnsupported() throws Exception {
        try (Connection conn = getConnection()) {
            // Use reflection to simulate an Azure DW connection.
            Field f1 = SQLServerConnection.class.getDeclaredField("isAzureDW");
            f1.setAccessible(true);
            f1.set(conn, true);

            Field f2 = SQLServerConnection.class.getDeclaredField("isAzure");
            f2.setAccessible(true);
            f2.set(conn, true);

            SQLServerConnection sqlServerConnection = (SQLServerConnection) conn;
            setSpColumns170Supported(sqlServerConnection, Boolean.FALSE);

            DatabaseMetaData databaseMetaData = conn.getMetaData();

            try (ResultSet rs = databaseMetaData.getColumns(conn.getCatalog(), "dbo", tableName, null)) {
                assertNotNull(rs, "ResultSet should not be null on the Azure DW path");

                ResultSetMetaData rsmd = rs.getMetaData();
                assertTrue(rsmd.getColumnCount() >= 18, "Should have the standard getColumns() metadata shape");
            }

            assertEquals(Boolean.FALSE, getSpColumns170Supported(sqlServerConnection),
                    "the cached sp_columns_170 state should remain unsupported on the Azure DW path");
        }
    }

    /**
     * Seeds the tri-state sp_columns_170 support cached on the connection. The mutator is package private on
     * SQLServerConnection, so it is invoked reflectively from this test package.
     */
    private static void setSpColumns170Supported(SQLServerConnection conn, Boolean supported) {
        try {
            java.lang.reflect.Method method = SQLServerConnection.class.getDeclaredMethod("setSpColumns170Supported",
                    Boolean.class);
            method.setAccessible(true);
            method.invoke(conn, supported);
        } catch (Exception e) {
            fail("Unable to seed sp_columns_170 support: " + e.getMessage());
        }
    }

    /**
     * Reads the tri-state sp_columns_170 support cached on the connection. The accessor is package private on
     * SQLServerConnection, so it is invoked reflectively from this test package.
     */
    private static Boolean getSpColumns170Supported(SQLServerConnection conn) {
        try {
            java.lang.reflect.Method method = SQLServerConnection.class.getDeclaredMethod("getSpColumns170Supported");
            method.setAccessible(true);
            return (Boolean) method.invoke(conn);
        } catch (Exception e) {
            fail("Unable to read sp_columns_170 support: " + e.getMessage());
            return null;
        }
    }

    @Tag(Constants.xAzureSQLDW)
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testGetIndexInfoPreservesNonRowstoreIndexes(boolean approximate) throws SQLException {
        String table = RandomUtil.getIdentifier("NonRowstoreIndexMetadata");
        String qualifiedTable = "[dbo]." + AbstractSQLGenerator.escapeIdentifier(table);
        String columnstoreTable = RandomUtil.getIdentifier("ClusteredColumnstoreMetadata");
        String qualifiedColumnstoreTable = "[dbo]." + AbstractSQLGenerator.escapeIdentifier(columnstoreTable);
        Set<String> expectedIndexes = new HashSet<>(Arrays.asList("IX_XML_PRIMARY", "IX_XML_PATH", "IX_XML_VALUE",
                "IX_XML_PROPERTY", "IX_SPATIAL", "IX_COLUMNSTORE", "IX_INCLUDE"));

        try (Connection con = getConnection(); Statement stmt = con.createStatement()) {
            try {
                stmt.execute("SET ANSI_NULLS ON; SET ANSI_PADDING ON; SET ANSI_WARNINGS ON; "
                        + "SET ARITHABORT ON; SET CONCAT_NULL_YIELDS_NULL ON; SET QUOTED_IDENTIFIER ON; "
                        + "SET NUMERIC_ROUNDABORT OFF;");
                stmt.execute("CREATE TABLE " + qualifiedTable
                        + " (id INT NOT NULL PRIMARY KEY CLUSTERED, payload XML NOT NULL, shape GEOMETRY, "
                        + "key_col INT NOT NULL, included_col NVARCHAR(100))");
                stmt.execute("CREATE NONCLUSTERED INDEX IX_INCLUDE ON " + qualifiedTable
                        + " (key_col) INCLUDE (included_col)");
                stmt.execute("CREATE NONCLUSTERED COLUMNSTORE INDEX IX_COLUMNSTORE ON " + qualifiedTable
                        + " (key_col, included_col)");
                stmt.execute("CREATE PRIMARY XML INDEX IX_XML_PRIMARY ON " + qualifiedTable + " (payload)");
                for (String type : new String[] {"PATH", "VALUE", "PROPERTY"}) {
                    stmt.execute("CREATE XML INDEX IX_XML_" + type + " ON " + qualifiedTable
                            + " (payload) USING XML INDEX IX_XML_PRIMARY FOR " + type);
                }
                stmt.execute("CREATE SPATIAL INDEX IX_SPATIAL ON " + qualifiedTable
                        + " (shape) USING GEOMETRY_GRID WITH (BOUNDING_BOX = (0, 0, 100, 100))");
                stmt.execute("CREATE TABLE " + qualifiedColumnstoreTable + " (a INT, b INT)");
                stmt.execute(
                        "CREATE CLUSTERED COLUMNSTORE INDEX IX_CLUSTERED_COLUMNSTORE ON " + qualifiedColumnstoreTable);

                DatabaseMetaData metadata = con.getMetaData();
                for (String catalog : new String[] {null, con.getCatalog()}) {
                    Set<String> actualIndexes = new HashSet<>();
                    Set<String> indexColumns = new HashSet<>();
                    int primaryKeyRows = 0;
                    int columnstoreRows = 0;
                    try (ResultSet rs = metadata.getIndexInfo(catalog, "dbo", table, false, approximate)) {
                        assertEquals(13, rs.getMetaData().getColumnCount());
                        while (rs.next()) {
                            String indexName = rs.getString("INDEX_NAME");
                            if (null == indexName) {
                                assertEquals(DatabaseMetaData.tableIndexStatistic, rs.getShort("TYPE"));
                                continue;
                            }
                            String column = rs.getString("COLUMN_NAME");
                            assertTrue(indexColumns.add(indexName + ":" + column), "Duplicate index column metadata");
                            assertTrue(rs.getShort("ORDINAL_POSITION") > 0);
                            if (expectedIndexes.contains(indexName)) {
                                actualIndexes.add(indexName);
                                if (indexName.startsWith("IX_XML_")) {
                                    assertEquals("payload", column);
                                    assertEquals(DatabaseMetaData.tableIndexOther, rs.getShort("TYPE"));
                                    assertEquals(1, rs.getShort("ORDINAL_POSITION"));
                                } else if ("IX_SPATIAL".equals(indexName)) {
                                    assertEquals("shape", column);
                                    assertEquals(4, rs.getShort("TYPE"));
                                } else if ("IX_INCLUDE".equals(indexName)) {
                                    assertEquals("key_col", column, "Rowstore INCLUDE columns must not be returned");
                                } else {
                                    assertTrue("key_col".equals(column) || "included_col".equals(column));
                                    assertEquals(6, rs.getShort("TYPE"));
                                    columnstoreRows++;
                                }
                            } else {
                                assertEquals(DatabaseMetaData.tableIndexClustered, rs.getShort("TYPE"));
                                assertEquals("id", column);
                                primaryKeyRows++;
                            }
                        }
                    }
                    assertEquals(expectedIndexes, actualIndexes, "All non-rowstore index categories must be preserved");
                    assertEquals(1, primaryKeyRows);
                    assertEquals(2, columnstoreRows);

                    Set<String> clusteredColumns = new HashSet<>();
                    try (ResultSet rs = metadata.getIndexInfo(catalog, "dbo", columnstoreTable, false, approximate)) {
                        while (rs.next()) {
                            if ("IX_CLUSTERED_COLUMNSTORE".equals(rs.getString("INDEX_NAME"))) {
                                assertTrue(clusteredColumns.add(rs.getString("COLUMN_NAME")));
                                assertEquals(5, rs.getShort("TYPE"));
                                assertTrue(rs.getShort("ORDINAL_POSITION") > 0);
                            }
                        }
                    }
                    assertEquals(new HashSet<>(Arrays.asList("a", "b")), clusteredColumns);
                }
            } finally {
                TestUtils.dropTableIfExists(qualifiedTable, stmt);
                TestUtils.dropTableIfExists(qualifiedColumnstoreTable, stmt);
            }
        }
    }

    @BeforeAll
    public static void setupTable() throws Exception {
        setConnection();

        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE " + AbstractSQLGenerator.escapeIdentifier(tableName)
                    + " ([col_1] int NOT NULL, [col%2] varchar(200), [col[3] decimal(15,2))");
            stmt.execute("CREATE FUNCTION " + AbstractSQLGenerator.escapeIdentifier(functionName)
                    + " (@p1 INT, @p2 INT) RETURNS INT AS BEGIN DECLARE @result INT; SET @result = @p1 + @p2; RETURN @result; END");
        }
    }

    @AfterAll
    public static void terminate() throws SQLException {
        try (Connection connection = getConnection(); Statement stmt = connection.createStatement()) {
            TestUtils.dropTableIfExists(tableName, stmt);
            TestUtils.dropFunctionIfExists(functionName, stmt);
            TestUtils.dropTableWithSchemaIfExists(tableNameWithSchema, stmt);
            TestUtils.dropProcedureWithSchemaIfExists(sprocWithSchema, stmt);
            TestUtils.dropSchemaIfExists(schema, stmt);
        }
    }

    @Nested
    public class DatabaseMetadataGetIndexInfoTest extends AbstractTest {
        String tableName = AbstractSQLGenerator.escapeIdentifier("DBMetadataTestTable");
        String col1Name = AbstractSQLGenerator.escapeIdentifier(RandomUtil.getIdentifier("col1"));
        String col2Name = AbstractSQLGenerator.escapeIdentifier(RandomUtil.getIdentifier("col2"));
        String col3Name = AbstractSQLGenerator.escapeIdentifier(RandomUtil.getIdentifier("col3"));

        @BeforeEach
        public void init() throws SQLException {
            try (Connection con = getConnection()) {
                con.setAutoCommit(false);
                try (Statement stmt = con.createStatement()) {
                    TestUtils.dropTableIfExists(tableName, stmt);
                    String createTableSQL = "CREATE TABLE " + tableName + " (" + col1Name + " INT, " + col2Name
                            + " INT, "
                            + col3Name + " INT)";

                    stmt.executeUpdate(createTableSQL);
                    assertNull(connection.getWarnings(),
                            TestResource.getResource("R_noSQLWarningsCreateTableConnection"));
                    assertNull(stmt.getWarnings(), TestResource.getResource("R_noSQLWarningsCreateTableStatement"));

                    String createClusteredIndexSQL = "CREATE CLUSTERED INDEX IDX_Clustered ON " + tableName + "("
                            + col1Name
                            + ")";
                    stmt.executeUpdate(createClusteredIndexSQL);
                    assertNull(connection.getWarnings(),
                            TestResource.getResource("R_noSQLWarningsCreateIndexConnection"));
                    assertNull(stmt.getWarnings(), TestResource.getResource("R_noSQLWarningsCreateIndexStatement"));

                    String createNonClusteredIndexSQL = "CREATE NONCLUSTERED INDEX IDX_NonClustered ON " + tableName
                            + "("
                            + col2Name + ")";
                    stmt.executeUpdate(createNonClusteredIndexSQL);
                    assertNull(connection.getWarnings(),
                            TestResource.getResource("R_noSQLWarningsCreateIndexConnection"));
                    assertNull(stmt.getWarnings(), TestResource.getResource("R_noSQLWarningsCreateIndexStatement"));

                    String createColumnstoreIndexSQL = "CREATE COLUMNSTORE INDEX IDX_Columnstore ON " + tableName + "("
                            + col3Name + ")";
                    stmt.executeUpdate(createColumnstoreIndexSQL);
                    assertNull(connection.getWarnings(),
                            TestResource.getResource("R_noSQLWarningsCreateIndexConnection"));
                    assertNull(stmt.getWarnings(), TestResource.getResource("R_noSQLWarningsCreateIndexStatement"));
                }
                con.commit();
            }
        }

        @AfterEach
        public void terminate() throws SQLException {
            try (Connection con = getConnection(); Statement stmt = con.createStatement()) {
                try {
                    TestUtils.dropTableIfExists(tableName, stmt);
                } catch (SQLException e) {
                    fail(TestResource.getResource("R_unexpectedException") + e.getMessage());
                }
            }
        }

        @Test
        public void testGetIndexInfo() throws SQLException {
            ResultSet rs1 = null;
            try (Connection connection = getConnection()) {
                String catalog = connection.getCatalog();
                String schema = "dbo";
                String table = "DBMetadataTestTable";
                DatabaseMetaData dbMetadata = connection.getMetaData();
                rs1 = dbMetadata.getIndexInfo(catalog, schema, table, false, false);

                boolean hasClusteredIndex = false;
                boolean hasNonClusteredIndex = false;
                boolean hasColumnstoreIndex = false;

                while (rs1.next()) {
                    String indexName = rs1.getString("INDEX_NAME");

                    if (indexName != null && indexName.contains("Columnstore")) {
                        hasColumnstoreIndex = true;
                    } else if (indexName != null && indexName.contains("NonClustered")) {
                        hasNonClusteredIndex = true;
                    } else if (indexName != null && indexName.contains("Clustered")) {
                        hasClusteredIndex = true;
                    }
                }

                // Verify that the expected indexes are present
                assertTrue(hasColumnstoreIndex, "COLUMNSTORE index not found.");
                assertTrue(hasClusteredIndex, "CLUSTERED index not found.");
                assertTrue(hasNonClusteredIndex, "NONCLUSTERED index not found.");
            }
        }

        @Test
        public void testGetIndexInfoCaseSensitivity() throws SQLException {
            ResultSet rs1, rs2 = null;
            try (Connection connection = getConnection()) {
                String catalog = connection.getCatalog();
                String schema = "dbo";
                String table = "DBMetadataTestTable";

                DatabaseMetaData dbMetadata = connection.getMetaData();
                rs1 = dbMetadata.getIndexInfo(catalog, schema, table, false, false);
                rs2 = dbMetadata.getIndexInfo(catalog, schema, table.toUpperCase(), false, false);

                while (rs1.next() && rs2.next()) {
                    String indexType = rs1.getString("TYPE");
                    String indexName = rs1.getString("INDEX_NAME");
                    String catalogName = rs1.getString("TABLE_CAT");
                    String schemaName = rs1.getString("TABLE_SCHEM");
                    String tableName = rs1.getString("TABLE_NAME");
                    boolean isUnique = rs1.getBoolean("NON_UNIQUE");
                    String columnName = rs1.getString("COLUMN_NAME");
                    int columnOrder = rs1.getInt("ORDINAL_POSITION");

                    assertEquals(catalogName, rs2.getString("TABLE_CAT"));
                    assertEquals(schemaName, rs2.getString("TABLE_SCHEM"));
                    assertEquals(tableName, rs2.getString("TABLE_NAME"));
                    assertEquals(indexName, rs2.getString("INDEX_NAME"));
                    assertEquals(indexType, rs2.getString("TYPE"));
                    assertEquals(isUnique, rs2.getBoolean("NON_UNIQUE"));
                    assertEquals(columnName, rs2.getString("COLUMN_NAME"));
                    assertEquals(columnOrder, rs2.getInt("ORDINAL_POSITION"));
                }
            }
        }

        @Test
        public void testGetIndexInfoResultSetNextAfterFalse() throws SQLException {
            try (Connection connection = getConnection()) {
                String catalog = connection.getCatalog();
                String schema = "dbo";
                String table = "DBMetadataTestTable";
                DatabaseMetaData dbMetadata = connection.getMetaData();
                
                try (ResultSet rs = dbMetadata.getIndexInfo(catalog, schema, table, false, false)) {
                    // First, enumerate all rows
                    int rowCount = 0;
                    while (rs.next()) {
                        rowCount++;
                        assertNotNull(rs.getString("TABLE_NAME"));
                    }
                    
                    assertTrue(rowCount > 0, "Expected at least one index row");
                    
                    // Now test the critical fix: calling next() after it returned false should not throw exception
                    boolean hasMore1 = rs.next();
                    assertFalse(hasMore1, "next() after end of ResultSet should return false");
                    
                    // Test multiple calls to next() after end - all should return false without exception
                    boolean hasMore2 = rs.next();
                    assertFalse(hasMore2, "Second call to next() after end should also return false");
                    
                    // Test the exact pattern from issue #2758 - checking completion with !rs.next()
                    boolean isComplete = !rs.next();
                    assertTrue(isComplete, "Pattern from issue: !rs.next() should return true when at end");
                }
            }
        }

        @Test
        @Tag(Constants.xAzureSQLDW)
        @Tag(Constants.xAzureSQLDB)
        public void testGetIndexInfoCollationConflict() throws SQLException {
            /**
             * Test case for GitHub Issue #2856: SQLServerDatabaseMetaData getIndexInfo collation conflict reproduction
             * 
             * This test reproduces the collation conflict issue where getIndexInfo() fails when 
             * server collation differs from database collation in INDEX_INFO_COMBINED_QUERY.
             */
            
            UUID id = UUID.randomUUID();
            String testDbName = "CollationTestDB" + id;
            String testTableName = AbstractSQLGenerator.escapeIdentifier(RandomUtil.getIdentifier("CollationTestTable"));
            
            try (Connection masterConnection = getConnection()) {
                TestUtils.dropDatabaseIfExists(testDbName, connectionString);
                
                // Create test database with different collation
                try (Statement stmt = masterConnection.createStatement()) {
                    stmt.execute(String.format("CREATE DATABASE [%s] COLLATE Finnish_Swedish_CI_AS", testDbName));
                }
                // Connect to the new database and test getIndexInfo
                testGetIndexInfoInDifferentCollationDatabase(testDbName, testTableName);
                
            } catch (Exception e) {
                fail(TestResource.getResource("R_unexpectedErrorMessage") + e.getMessage());
            } finally {
                TestUtils.dropDatabaseIfExists(testDbName, connectionString);
            }
        }
        
        /**
         * Test getIndexInfo with the different collation database
         */
        private void testGetIndexInfoInDifferentCollationDatabase(String dbName, String tableName) throws SQLException {
            try (Connection connection = getConnection(); Statement stmt = connection.createStatement()) {
                // Switch to the test database with different collation
                stmt.execute(String.format("USE [%s]", dbName));
                
                // Create test table and indexes in the different collation database
                setupTestTableWithIndexes(connection, tableName);
                
                DatabaseMetaData dbmd = connection.getMetaData();
                
                // Test getIndexInfo - this should trigger INDEX_INFO_COMBINED_QUERY
                try (ResultSet rs = dbmd.getIndexInfo(null, "dbo", tableName.replaceAll("\\[|\\]", ""), false, false)) {
                    boolean foundIndexes = false;
                    int count = 0;
                    
                    while (rs.next() && count < 20) {
                        String indexName = rs.getString("INDEX_NAME");
                        
                        if (indexName != null) {
                            foundIndexes = true;
                        }
                        count++;
                    }
                    assertTrue(foundIndexes, "Should find indexes on the test table");
                }
            }
        }
        
        /**
         * Create test table with mixed collation columns and indexes
         */
        private void setupTestTableWithIndexes(Connection connection, String tableName) throws SQLException {
            // Clean up any existing test table first
            try (Statement stmt = connection.createStatement()) {
                TestUtils.dropTableIfExists(tableName.replaceAll("\\[|\\]", ""), stmt);
            }
            
            // Create table with mixed collation columns
            String createTableSql = 
                "CREATE TABLE " + tableName + " (" +
                "ID INT IDENTITY(1,1) PRIMARY KEY, " +
                "NameDefault NVARCHAR(100), " +  // Will inherit Finnish_Swedish_CI_AS
                "NameLatin1 NVARCHAR(100) COLLATE SQL_Latin1_General_CP1_CI_AS, " +  // Explicit Latin1
                "NameFinnish NVARCHAR(100), " +  // Will inherit Finnish_Swedish_CI_AS
                "Description NVARCHAR(255)" +   // Will inherit Finnish_Swedish_CI_AS
                ")";
            
            try (PreparedStatement stmt = connection.prepareStatement(createTableSql)) {
                stmt.executeUpdate();
            }
            
            // Insert test data
            String insertSql = "INSERT INTO " + tableName + " (NameDefault, NameLatin1, NameFinnish, Description) VALUES (?, ?, ?, ?)";
            try (PreparedStatement stmt = connection.prepareStatement(insertSql)) {
                stmt.setString(1, "Testiarvo1");      // Default (Finnish)
                stmt.setString(2, "TestValue1");      // Latin1 
                stmt.setString(3, "Ääkköset1");       // Finnish with special chars
                stmt.setString(4, "Kuvaus 1");        // Description in Finnish
                stmt.executeUpdate();
                
                stmt.setString(1, "Testiarvo2");      // Default (Finnish)
                stmt.setString(2, "TestValue2");      // Latin1
                stmt.setString(3, "Öljytuote2");      // Finnish with special chars  
                stmt.setString(4, "Kuvaus 2");        // Description in Finnish
                stmt.executeUpdate();
            }
            
            // Create indexes that may trigger collation conflicts in INDEX_INFO_COMBINED_QUERY
            String[] indexQueries = {
                "CREATE NONCLUSTERED INDEX " + AbstractSQLGenerator.escapeIdentifier("IX_CollationTest_Default") + " ON " + tableName + " (NameDefault)",
                "CREATE NONCLUSTERED INDEX " + AbstractSQLGenerator.escapeIdentifier("IX_CollationTest_Latin1") + " ON " + tableName + " (NameLatin1)", 
                "CREATE NONCLUSTERED INDEX " + AbstractSQLGenerator.escapeIdentifier("IX_CollationTest_Finnish") + " ON " + tableName + " (NameFinnish)",
                "CREATE NONCLUSTERED INDEX " + AbstractSQLGenerator.escapeIdentifier("IX_CollationTest_Mixed") + " ON " + tableName + " (NameDefault, NameLatin1, NameFinnish)"
            };
            
            for (String indexSql : indexQueries) {
                try (PreparedStatement stmt = connection.prepareStatement(indexSql)) {
                    stmt.executeUpdate();
                }
            }
        }

        /**
         * Test for ORDINAL_POSITION = 0 regression with INCLUDE (non-key) columns.
         * 
         * Validates that getIndexInfo() does NOT return rows for INCLUDE columns of 
         * nonclustered indexes, and that no ORDINAL_POSITION value of 0 appears in 
         * the result set. This was a regression introduced in PR #2598 where the 
         * supplemental sys.index_columns query used "ic.key_ordinal = 0" as the filter,
         * which inadvertently matched INCLUDE columns (not just columnstore columns).
         * 
         * Reproduces the exact scenario from customer escalation Case #2604210040006680:
         * CREATE INDEX ... INCLUDE (...) causes ORDINAL_POSITION = 0 which breaks 
         * downstream consumers that compute (ordinal - 1) for array indexing.
         */
        @Test
        public void testGetIndexInfoDoesNotReturnIncludeColumnsWithOrdinalZero() throws SQLException {
            String includeTestTable = AbstractSQLGenerator.escapeIdentifier("IndexInfoIncludeColTest");
            
            try (Connection connection = getConnection(); Statement stmt = connection.createStatement()) {
                // Setup: Create table with an index that has INCLUDE columns
                TestUtils.dropTableIfExists("IndexInfoIncludeColTest", stmt);
                
                stmt.executeUpdate(
                    "CREATE TABLE " + includeTestTable + " (" +
                    "ID INT NOT NULL, " +
                    "KeyCol1 INT NOT NULL, " +
                    "KeyCol2 INT NOT NULL, " +
                    "IncludedCol1 NVARCHAR(100), " +
                    "IncludedCol2 NVARCHAR(200)" +
                    ")"
                );
                
                // Create a nonclustered index with INCLUDE columns — the exact pattern
                // that caused ORDINAL_POSITION = 0 in driver 13.x
                stmt.executeUpdate(
                    "CREATE NONCLUSTERED INDEX IX_WithInclude ON " + includeTestTable + 
                    " (KeyCol1, KeyCol2) INCLUDE (IncludedCol1, IncludedCol2)"
                );
                
                // Also create a columnstore index to ensure it still gets returned
                stmt.executeUpdate(
                    "CREATE NONCLUSTERED COLUMNSTORE INDEX IX_Columnstore ON " + includeTestTable + 
                    " (IncludedCol1, IncludedCol2)"
                );
                
                String catalog = connection.getCatalog();
                DatabaseMetaData dbMetadata = connection.getMetaData();
                
                try (ResultSet rs = dbMetadata.getIndexInfo(catalog, "dbo", "IndexInfoIncludeColTest", false, false)) {
                    boolean foundColumnstoreIndex = false;
                    boolean foundKeyCol1 = false;
                    boolean foundKeyCol2 = false;
                    
                    while (rs.next()) {
                        short ordinalPosition = rs.getShort("ORDINAL_POSITION");
                        String columnName = rs.getString("COLUMN_NAME");
                        String indexName = rs.getString("INDEX_NAME");
                        
                        // CRITICAL ASSERTION: No ORDINAL_POSITION should ever be 0
                        // This is the exact regression that broke TDV (Case #2604210040006680)
                        assertTrue(ordinalPosition > 0 || rs.wasNull(),
                            "ORDINAL_POSITION must be > 0 (JDBC spec requires positions starting at 1). " +
                            "Found ORDINAL_POSITION = " + ordinalPosition + " for column '" + columnName + 
                            "' in index '" + indexName + "'. This indicates INCLUDE columns are being " +
                            "returned with key_ordinal = 0, which is the regression from PR #2598.");
                        
                        // Verify INCLUDE columns are NOT returned as separate rows
                        // (they should not appear at all — sp_statistics never returned them)
                        if ("IX_WithInclude".equals(indexName)) {
                            assertFalse("IncludedCol1".equals(columnName),
                                "INCLUDE column 'IncludedCol1' should NOT appear in getIndexInfo() result set. " +
                                "Only key columns should be returned for B-tree indexes.");
                            assertFalse("IncludedCol2".equals(columnName),
                                "INCLUDE column 'IncludedCol2' should NOT appear in getIndexInfo() result set. " +
                                "Only key columns should be returned for B-tree indexes.");
                            
                            if ("KeyCol1".equals(columnName)) foundKeyCol1 = true;
                            if ("KeyCol2".equals(columnName)) foundKeyCol2 = true;
                        }
                        
                        // Verify columnstore indexes ARE still returned (the original fix goal)
                        if (indexName != null && indexName.equals("IX_Columnstore")) {
                            foundColumnstoreIndex = true;
                        }
                    }
                    
                    // Key columns of the nonclustered index should still be returned
                    assertTrue(foundKeyCol1, "Key column 'KeyCol1' should be present in getIndexInfo() results");
                    assertTrue(foundKeyCol2, "Key column 'KeyCol2' should be present in getIndexInfo() results");
                    
                    // Columnstore index should still be returned (PR #2598's original goal)
                    assertTrue(foundColumnstoreIndex, 
                        "Columnstore index 'IX_Columnstore' should still be returned by getIndexInfo(). " +
                        "The fix for INCLUDE columns must not remove columnstore index support.");
                }
            } finally {
                try (Connection connection = getConnection(); Statement stmt = connection.createStatement()) {
                    TestUtils.dropTableIfExists("IndexInfoIncludeColTest", stmt);
                }
            }
        }
    }

    private void setupProcedures(String schemaName, String proc1, String proc1Body,
            String proc2, String proc2Body) throws SQLException {
        String escapedSchema = AbstractSQLGenerator.escapeIdentifier(schemaName);
        String escapedProc1 = AbstractSQLGenerator.escapeIdentifier(proc1);
        String escapedProc2 = AbstractSQLGenerator.escapeIdentifier(proc2);

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            stmt.executeUpdate(
                    "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '" + schemaName + "') " +
                            "EXEC('CREATE SCHEMA " + escapedSchema + "')");

            stmt.executeUpdate("IF OBJECT_ID('" + schemaName + "." + proc1 + "', 'P') IS NOT NULL " +
                    "DROP PROCEDURE " + escapedSchema + "." + escapedProc1);
            stmt.executeUpdate("CREATE PROCEDURE " + escapedSchema + "." + escapedProc1 + " " + proc1Body);

            stmt.executeUpdate("IF OBJECT_ID('" + schemaName + "." + proc2 + "', 'P') IS NOT NULL " +
                    "DROP PROCEDURE " + escapedSchema + "." + escapedProc2);
            stmt.executeUpdate("CREATE PROCEDURE " + escapedSchema + "." + escapedProc2 + " " + proc2Body);
        }
    }

    private void setupFunctions(String schemaName, String func1, String func1Body,
            String func2, String func2Body) throws SQLException {
        String escapedSchema = AbstractSQLGenerator.escapeIdentifier(schemaName);
        String escapedFunc1 = AbstractSQLGenerator.escapeIdentifier(func1);
        String escapedFunc2 = AbstractSQLGenerator.escapeIdentifier(func2);

        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            stmt.executeUpdate(
                    "IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '" + schemaName + "') " +
                            "EXEC('CREATE SCHEMA " + escapedSchema + "')");

            stmt.executeUpdate("IF OBJECT_ID('" + schemaName + "." + func1 + "', 'FN') IS NOT NULL " +
                    "DROP FUNCTION " + escapedSchema + "." + escapedFunc1);
            stmt.executeUpdate("CREATE FUNCTION " + escapedSchema + "." + escapedFunc1 + " " + func1Body);

            stmt.executeUpdate("IF OBJECT_ID('" + schemaName + "." + func2 + "', 'FN') IS NOT NULL " +
                    "DROP FUNCTION " + escapedSchema + "." + escapedFunc2);
            stmt.executeUpdate("CREATE FUNCTION " + escapedSchema + "." + escapedFunc2 + " " + func2Body);
        }
    }

    /**
     * Test to verify getProcedures() metadata structure and PROCEDURE_TYPE values
     * getProcedures() internally calls sp_stored_procedures and PROCEDURE_TYPE is returned as 2 always
     *
     * @throws SQLException
     */
    @Test
    public void testGetProceduresMetadataValidation() throws SQLException {
        String schemaName = "test_schema" + uuid;
        String proc1 = "sp_test1" + uuid;
        String proc2 = "sp_test2" + uuid;

        setupProcedures(schemaName,
                proc1, "AS BEGIN SELECT 1; END",
                proc2, "@val INT AS BEGIN SELECT @val * 2; END");

        try (Connection conn = getConnection()) {
            DatabaseMetaData metaData = conn.getMetaData();
            String[] expectedCols = {
                    "PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME", "NUM_INPUT_PARAMS",
                    "NUM_OUTPUT_PARAMS", "NUM_RESULT_SETS", "REMARKS", "PROCEDURE_TYPE"
            };

            try (ResultSet rs = metaData.getProcedures(null, schemaName, "sp_test%")) {
                ResultSetMetaData rsMeta = rs.getMetaData();
                assertEquals(expectedCols.length, rsMeta.getColumnCount());

                for (int i = 1; i <= rsMeta.getColumnCount(); i++) {
                    assertEquals(expectedCols[i - 1], rsMeta.getColumnName(i));
                }

                boolean foundProcedure = false;
                int rowCount = 0;
                while (rs.next() && rowCount < 5) {
                    foundProcedure = true;
                    rowCount++;

                    // Verify required fields are not null/empty
                    assertNotNull(rs.getString("PROCEDURE_CAT"));
                    assertNotNull(rs.getString("PROCEDURE_SCHEM"));
                    assertNotNull(rs.getString("PROCEDURE_NAME"));

                    // Verify PROCEDURE_TYPE - should be 2
                    int procedureType = rs.getInt("PROCEDURE_TYPE");
                    assertEquals(2, procedureType);

                    // Verify parameter counts are -1 (unknown) as per JDBC spec
                    assertEquals(-1, rs.getInt("NUM_INPUT_PARAMS"));
                    assertEquals(-1, rs.getInt("NUM_OUTPUT_PARAMS"));
                    assertEquals(-1, rs.getInt("NUM_RESULT_SETS"));
                }

                assertTrue(foundProcedure, "At least one procedure should be found in schema");
                System.out.println("Verified " + rowCount + " procedures with PROCEDURE_TYPE = 2");

            }
        } finally {
            try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
                TestUtils.dropProcedureWithSchemaIfExists(schemaName + "." + proc1, stmt);
                TestUtils.dropProcedureWithSchemaIfExists(schemaName + "." + proc2, stmt);

                TestUtils.dropSchemaIfExists(schemaName, stmt);
            }
        }
    }

    /**
     * Test to verify getFunctions() metadata structure and FUNCTION_TYPE values
     * getFunctions() internally calls sp_stored_functions and FUNCTION_TYPE is returned as 2 always
     *
     * @throws SQLException
     */
    @Test
    public void testGetFunctionsMetadataValidation() throws SQLException {
        String schemaName = "test_schema" + uuid;
        String func1 = "fn_test1" + uuid;
        String func2 = "fn_test2" + uuid;

        setupFunctions(schemaName,
                func1, "() RETURNS INT AS BEGIN RETURN 42; END",
                func2, "(@val INT) RETURNS INT AS BEGIN RETURN @val * 2; END");

        try (Connection conn = getConnection()) {
            DatabaseMetaData metaData = conn.getMetaData();
            String[] expectedCols = {
                    "FUNCTION_CAT", "FUNCTION_SCHEM", "FUNCTION_NAME", "NUM_INPUT_PARAMS",
                    "NUM_OUTPUT_PARAMS", "NUM_RESULT_SETS", "REMARKS", "FUNCTION_TYPE"
            };

            try (ResultSet rs = metaData.getFunctions(null, schemaName, "fn_test%")) {
                ResultSetMetaData rsMeta = rs.getMetaData();
                assertEquals(expectedCols.length, rsMeta.getColumnCount());
                for (int i = 1; i <= rsMeta.getColumnCount(); i++) {
                    assertEquals(expectedCols[i - 1], rsMeta.getColumnName(i));
                }

                boolean foundFunction = false;
                int rowCount = 0;
                while (rs.next() && rowCount < 5) {
                    foundFunction = true;
                    rowCount++;

                    // Verify required fields are not null/empty
                    assertNotNull(rs.getString("FUNCTION_CAT"));
                    assertNotNull(rs.getString("FUNCTION_SCHEM"));
                    assertNotNull(rs.getString("FUNCTION_NAME"));

                    // Verify FUNCTION_TYPE - should be 2
                    int functionType = rs.getInt("FUNCTION_TYPE");
                    assertEquals(2, functionType);

                    // Verify parameter counts are -1 (unknown) as per JDBC spec
                    assertEquals(-1, rs.getInt("NUM_INPUT_PARAMS"));
                    assertEquals(-1, rs.getInt("NUM_OUTPUT_PARAMS"));
                    assertEquals(-1, rs.getInt("NUM_RESULT_SETS"));
                }

                assertTrue(foundFunction, "At least one function should be found in schema");
                System.out.println("Verified " + rowCount + " functions with FUNCTION_TYPE = 2");

            }
        } finally {
            try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
                TestUtils.dropFunctionWithSchemaIfExists(schemaName + "." + func1, stmt);
                TestUtils.dropFunctionWithSchemaIfExists(schemaName + "." + func2, stmt);

                TestUtils.dropSchemaIfExists(schemaName, stmt);
            }
        }
    }

    /**
     * Test to verify getProcedures() with controlled data using specific procedures
     * getProcedures() internally calls sp_stored_procedures and PROCEDURE_NAME is returned with numbered suffix always
     *
     * @throws SQLException
     */
    @Test
    public void testGetProceduresWithData() throws SQLException {
        String schemaName = "test_Schema" + uuid;
        String proc1 = "sproc_test1" + uuid;
        String proc2 = "sproc_test2" + uuid;

        setupProcedures(schemaName,
                proc1, "AS BEGIN SELECT 1; END",
                proc2, "@val INT AS BEGIN SELECT @val * 2; END");

        try (Connection conn = getConnection()) {
            DatabaseMetaData metaData = conn.getMetaData();
            try (ResultSet rs = metaData.getProcedures(null, schemaName, "sproc_test%")) {
                Set<String> foundProcedures = new HashSet<>();
                while (rs.next()) {
                    foundProcedures.add(rs.getString("PROCEDURE_NAME"));
                    assertEquals(2, rs.getInt("PROCEDURE_TYPE"));
                }
                assertEquals(new HashSet<>(Arrays.asList(proc1 + ";1", proc2 + ";1")), foundProcedures);
            }
        } finally {
            try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
                TestUtils.dropProcedureWithSchemaIfExists(schemaName + "." + proc1, stmt);
                TestUtils.dropProcedureWithSchemaIfExists(schemaName + "." + proc2, stmt);

                TestUtils.dropSchemaIfExists(schemaName, stmt);
            }
        }
    }

    /**
     * Test to verify getFunctions() with controlled data using specific functions
     * getFunctions() internally calls sp_stored_functions and FUNCTION_NAME is returned with numbered suffix always
     * 
     * @throws SQLException
     */
    @Test
    public void testGetFunctionsWithData() throws SQLException {
        String schemaName = "test_Schema" + uuid;
        String func1 = "function_test1" + uuid;
        String func2 = "function_test2" + uuid;

        setupFunctions(schemaName,
                func1, "() RETURNS INT AS BEGIN RETURN 42; END",
                func2, "(@val INT) RETURNS INT AS BEGIN RETURN @val * 2; END");

        try (Connection conn = getConnection()) {
            DatabaseMetaData metaData = conn.getMetaData();
            try (ResultSet rs = metaData.getFunctions(null, schemaName, "function_test%")) {
                Set<String> foundFunctions = new HashSet<>();
                while (rs.next()) {
                    foundFunctions.add(rs.getString("FUNCTION_NAME"));
                    assertEquals(2, rs.getInt("FUNCTION_TYPE"));
                }
                assertEquals(new HashSet<>(Arrays.asList(func1 + ";0", func2 + ";0")), foundFunctions);
            }
        } finally {
            try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
                TestUtils.dropFunctionWithSchemaIfExists(schemaName + "." + func1, stmt);
                TestUtils.dropFunctionWithSchemaIfExists(schemaName + "." + func2, stmt);

                TestUtils.dropSchemaIfExists(schemaName, stmt);
            }
        }
    }

    /**
     * Test procedure columns retrieval with validation.
     * Internally calls sp_sproc_columns which returns numbered procedures
     */
    @Test
    public void testGetProcedureColumnsWithValidation() throws SQLException {
        String schemaName = "test_Schema" + uuid;
        String proc1 = "sproc_test1" + uuid;
        String proc2 = "sproc_test2" + uuid;

        // Setup procedures
        setupProcedures(schemaName,
                proc1, "@val INT AS BEGIN SELECT @val * 2; END",
                proc2, "@val INT AS BEGIN SELECT @val * 2; END");

        try (Connection conn = getConnection()) {
            DatabaseMetaData databaseMetaData = conn.getMetaData();

            // Fetch procedure columns
            try (ResultSet rs = databaseMetaData.getProcedureColumns(null, schemaName, "%", "%")) {
                int count = 0;
                while (rs.next()) {
                    String procedureName = rs.getString("PROCEDURE_NAME");
                    String schema = rs.getString("PROCEDURE_SCHEM");

                    // Validate procedure name
                    assertTrue(procedureName.equals(proc1 + ";1") || procedureName.equals(proc2 + ";1"),
                            "Unexpected procedure name: " + procedureName);

                    // Validate schema name
                    assertEquals(schemaName, schema, "Schema name does not match");

                    count++;
                }

                assertEquals(2, count, "Unexpected number of procedures found");
            }
        } finally {
            try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
                TestUtils.dropProcedureWithSchemaIfExists(schemaName + "." + proc1, stmt);
                TestUtils.dropProcedureWithSchemaIfExists(schemaName + "." + proc2, stmt);

                TestUtils.dropSchemaIfExists(schemaName, stmt);
            }
        }
    }

    /**
     * Test function columns retrieval with validation.
     * Internally calls sp_sproc_columns which returns numbered functions
     */
    @Test
    public void testGetFunctionColumnsWithValidation() throws SQLException {
        String schemaName = "test_Schema" + uuid;
        String func1 = "function_test1" + uuid;
        String func2 = "function_test2" + uuid;

        // Setup functions
        setupFunctions(schemaName,
                func1, "() RETURNS INT AS BEGIN RETURN 42; END",
                func2, "() RETURNS INT AS BEGIN RETURN 42; END");

        try (Connection conn = getConnection()) {
            DatabaseMetaData databaseMetaData = conn.getMetaData();

            // Fetch function columns
            try (ResultSet rs = databaseMetaData.getFunctionColumns(null, schemaName, "%", "%")) {
                int count = 0;
                while (rs.next()) {
                    String functionName = rs.getString("FUNCTION_NAME");
                    String schema = rs.getString("FUNCTION_SCHEM");

                    // Validate function name
                    assertTrue(functionName.equals(func1 + ";0") || functionName.equals(func2 + ";0"),
                            "Unexpected function name: " + functionName);

                    // Validate schema name
                    assertEquals(schemaName, schema, "Schema name does not match");

                    count++;
                }

                assertEquals(2, count, "Unexpected number of functions found");
            }
        } finally {
            try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
                TestUtils.dropFunctionWithSchemaIfExists(schemaName + "." + func1, stmt);
                TestUtils.dropFunctionWithSchemaIfExists(schemaName + "." + func2, stmt);

                TestUtils.dropSchemaIfExists(schemaName, stmt);
            }
        }
    }

    // ------------------------------------------------------------------------------------------------
    // Legacy FX DatabaseMetaData tests ported from tests/src/metadata/metadata.java and
    // tests/src/metadata-unit/fxUnitMetadata.java.
    // ------------------------------------------------------------------------------------------------

    /**
     * Verifies getTypeInfo reports the correct DATA_TYPE ids for the temporal types (datetimeoffset =
     * -155, time = 92, date = 91, datetime2 = 93).
     */
    @Test
    @Tag(Constants.legacyFx)
    @Tag(Constants.legacyFxMetadata)
    public void testTemporalTypeInfo() throws SQLException {
        Map<String, Integer> expected = new HashMap<>();
        expected.put("datetimeoffset", -155);
        expected.put("time", 92);
        expected.put("date", 91);
        expected.put("datetime2", 93);

        Set<String> seen = new HashSet<>();
        try (Connection conn = getConnection(); ResultSet rs = conn.getMetaData().getTypeInfo()) {
            while (rs.next()) {
                String name = rs.getString("TYPE_NAME");
                int dataType = rs.getInt("DATA_TYPE");
                if (expected.containsKey(name)) {
                    assertEquals(expected.get(name).intValue(), dataType,
                            "Mismatch in reported DATA_TYPE for " + name);
                    seen.add(name);
                }
            }
        }
        assertEquals(expected.keySet(), seen, "Not all temporal types were found in getTypeInfo()");
    }

    /**
     * Verifies supportsConvert can be called across the full matrix of common JDBC types without error.
     */
    @Test
    @Tag(Constants.legacyFx)
    @Tag(Constants.legacyFxMetadata)
    public void testSupportsConvertMatrix() throws SQLException {
        int[] types = {Types.BINARY, Types.VARBINARY, Types.CHAR, Types.VARCHAR, Types.NUMERIC, Types.DECIMAL,
                Types.FLOAT, Types.REAL, Types.BIGINT, Types.INTEGER, Types.SMALLINT, Types.TINYINT, Types.BIT,
                Types.TIMESTAMP, Types.LONGVARBINARY, Types.LONGVARCHAR};
        try (Connection conn = getConnection()) {
            DatabaseMetaData dbmd = conn.getMetaData();
            assertNotNull(dbmd);
            // SQL Server supports conversion between all of these types, so both the parameterless and
            // the from/to overloads must report true for every combination.
            assertTrue(dbmd.supportsConvert(), "supportsConvert() should return true");
            for (int from : types) {
                for (int to : types) {
                    assertTrue(dbmd.supportsConvert(from, to),
                            "supportsConvert(" + from + ", " + to + ") should return true");
                }
            }
        }
    }

    /**
     * Verifies getPseudoColumns returns a valid, well-formed result set.
     */
    @Test
    @Tag(Constants.legacyFx)
    @Tag(Constants.legacyFxMetadata)
    public void testGetPseudoColumns() throws SQLException {
        String[] expectedColumns = {"TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "DATA_TYPE",
                "COLUMN_SIZE", "DECIMAL_DIGITS", "NUM_PREC_RADIX", "COLUMN_USAGE", "REMARKS", "CHAR_OCTET_LENGTH",
                "IS_NULLABLE"};
        try (Connection conn = getConnection();
                ResultSet rs = conn.getMetaData().getPseudoColumns(null, null, "%", "%")) {
            assertNotNull(rs, "getPseudoColumns should return a non-null ResultSet");
            ResultSetMetaData rsmd = rs.getMetaData();
            assertNotNull(rsmd, "getPseudoColumns ResultSet should have metadata");
            assertEquals(expectedColumns.length, rsmd.getColumnCount(),
                    "getPseudoColumns should report the JDBC-specified number of columns");
            for (int i = 0; i < expectedColumns.length; i++) {
                assertEquals(expectedColumns[i], rsmd.getColumnName(i + 1),
                        "Unexpected column name at ordinal " + (i + 1));
            }
            // SQL Server does not support pseudo columns, so the result set must be empty.
            assertFalse(rs.next(), "getPseudoColumns should return an empty ResultSet for SQL Server");
        }
    }

    /**
     * Verifies getMaxLogicalLobSize returns a non-negative value.
     */
    @Test
    @Tag(Constants.legacyFx)
    @Tag(Constants.legacyFxMetadata)
    public void testGetMaxLogicalLobSize() throws SQLException {
        try (Connection conn = getConnection()) {
            long maxLobSize = conn.getMetaData().getMaxLogicalLobSize();
            assertTrue(maxLobSize >= 0, "getMaxLogicalLobSize should be non-negative");
        }
    }

    /**
     * Verifies generatedKeyAlwaysReturned returns true because the driver always supports retrieving
     * generated keys.
     */
    @Test
    @Tag(Constants.legacyFx)
    @Tag(Constants.legacyFxMetadata)
    public void testGeneratedKeyAlwaysReturned() throws SQLException {
        try (Connection conn = getConnection()) {
            assertTrue(conn.getMetaData().generatedKeyAlwaysReturned(),
                    "generatedKeyAlwaysReturned should return true");
        }
    }

    /**
     * Verifies the JDBC 4.x UDT-related metadata methods (getUDTs, getSuperTables, getSuperTypes,
     * getAttributes) can be invoked with null filters and return valid result sets without error.
     */
    @Test
    @Tag(Constants.legacyFx)
    @Tag(Constants.legacyFxMetadata)
    public void testGetUdtRelatedMetadata() throws SQLException {
        try (Connection conn = getConnection()) {
            DatabaseMetaData dbmd = conn.getMetaData();
            try (ResultSet rs = dbmd.getUDTs(null, null, "%", null)) {
                assertNotNull(rs, "getUDTs should return a non-null ResultSet");
            }
            try (ResultSet rs = dbmd.getSuperTables(null, "%", "%")) {
                assertNotNull(rs, "getSuperTables should return a non-null ResultSet");
            }
            try (ResultSet rs = dbmd.getSuperTypes(null, "%", "%")) {
                assertNotNull(rs, "getSuperTypes should return a non-null ResultSet");
            }
            try (ResultSet rs = dbmd.getAttributes(null, null, "%", "%")) {
                assertNotNull(rs, "getAttributes should return a non-null ResultSet");
            }
        }
    }

    /**
     * Verifies supportsRefCursors returns false because SQL Server does not support REF_CURSOR.
     */
    @Test
    @Tag(Constants.legacyFx)
    @Tag(Constants.legacyFxMetadata)
    public void testSupportsRefCursors() throws SQLException {
        try (Connection conn = getConnection()) {
            assertEquals(false, conn.getMetaData().supportsRefCursors(),
                    "SQL Server should not support REF_CURSOR");
        }
    }

    /**
     * Verifies getSchemas succeeds when the user database collation differs from the master collation
     * (regression VSTS #532970). Creates a database with a non-default binary collation, connects to
     * it, and calls getSchemas.
     */
    @Test
    @Tag(Constants.legacyFx)
    @Tag(Constants.legacyFxMetadata)
    @Tag(Constants.xAzureSQLDB)
    @Tag(Constants.xAzureSQLDW)
    public void testSchemaCollation() throws SQLException {
        String dbName = RandomUtil.getIdentifier("CollationTest");
        String escapedDbName = AbstractSQLGenerator.escapeIdentifier(dbName);
        try (Connection conn = getConnection(); Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE DATABASE " + escapedDbName + " COLLATE Polish_BIN");
            try {
                String userDbConnString = TestUtils.addOrOverrideProperty(connectionString, "databaseName", dbName);
                try (Connection userConn = PrepUtil.getConnection(userDbConnString);
                        ResultSet rs = userConn.getMetaData().getSchemas()) {
                    assertNotNull(rs, "getSchemas() should succeed on a collation-mismatched database");
                }
            } finally {
                // Attempt cleanup but do not let a DROP DATABASE failure mask the original test failure.
                try {
                    stmt.executeUpdate("DROP DATABASE " + escapedDbName);
                } catch (SQLException dropEx) {
                    // Cleanup failure is best-effort; log it so the leaked temp database is visible
                    // while still preserving any in-flight assertion failure.
                    System.out.println("Failed to drop temporary database " + escapedDbName + ": " + dropEx.getMessage());
                }
            }
        }
    }

}
