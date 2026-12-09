/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc.otel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;


class SqlStatementSanitizerTest {

    @Test
    void onlyRecognizedDataStatementsAreEligible() {
        for (String sql : new String[] {"SET PASSWORD MySecret", "CREATE LOGIN test WITH PASSWORD = MySecret",
                "BEGIN dbo.authenticate MySecret END", "CALL dbo.authenticate(MySecret)",
                "SELECT 1; [dbo].authenticate MySecret", "SELECT 1; authenticate MySecret"}) {
            assertNull(SqlStatementSanitizer.mask(sql));
        }
        assertEquals("INSERT INTO test VALUES (?)", SqlStatementSanitizer.mask("INSERT INTO test VALUES ('secret')"));
        assertEquals("UPDATE test SET x = ?", SqlStatementSanitizer.mask("UPDATE test SET x = 'secret'"));
        assertEquals("DELETE FROM test WHERE x = ?", SqlStatementSanitizer.mask("DELETE FROM test WHERE x = 'secret'"));
    }

    @Test
    void rejectsImplicitProcedureCallsAndJdbcCallEscapes() {
        String[] statements = {"dbo.authenticate @password = MySecret", "authenticate MySecret",
                "[dbo].[authenticate] @password = MySecret", "/* comment */ dbo.authenticate MySecret",
                "-- comment\ndbo.authenticate MySecret", "{call dbo.authenticate(MySecret)}",
                "{? = call dbo.authenticate(MySecret)}", "SELECT 1; dbo.authenticate MySecret",
                "SELECT 1; /* comment */ {call dbo.authenticate(MySecret)}"};
        for (String statement : statements) {
            assertNull(SqlStatementSanitizer.mask(statement));
        }
    }

    @Test
    void masksSingleQuotedUnicodeAndDoubleQuotedLiterals() {
        assertEquals("SELECT ?, ?", SqlStatementSanitizer.mask("SELECT N'SECRET', \"SECRET\""));
    }

    @Test
    void rejectsUnclosedDoubleQuotedLiteral() {
        assertNull(SqlStatementSanitizer.mask("SELECT \"SECRET"));
    }

    @Test
    void rejectsUnquotedExecuteArguments() {
        assertNull(SqlStatementSanitizer.mask("EXEC dbo.authenticate @password = MySecret"));
        assertNull(SqlStatementSanitizer.mask("execute dbo.authenticate @password = MySecret"));
    }

    @Test
    void rejectsExecuteAfterLeadingBlockComment() {
        assertNull(SqlStatementSanitizer.mask("/* comment */ EXEC dbo.authenticate @password = MySecret"));
    }

    @Test
    void rejectsExecuteInLaterStatement() {
        assertNull(SqlStatementSanitizer.mask("SELECT 1; EXEC dbo.authenticate @password = MySecret"));
    }

    @Test
    void rejectsExecuteAfterLeadingLineAndNestedComments() {
        String[] prefixes = {"-- comment\n", "-- comment\r\n", "/* outer /* nested */ comment */ ",
                " /* first */ -- second\r\n /* third */ "};
        for (String prefix : prefixes) {
            assertNull(SqlStatementSanitizer.mask(prefix + "EXECUTE dbo.authenticate @password = MySecret"));
        }
    }

    @Test
    void rejectsExecuteTokensRegardlessOfCase() {
        String[] keywords = {"EXEC", "exec", "eXeC", "EXECUTE", "execute", "eXeCuTe"};
        for (String keyword : keywords) {
            assertNull(SqlStatementSanitizer.mask("SELECT 1; " + keyword + " dbo.authenticate @password = MySecret"));
        }
    }

    @Test
    void rejectsExecuteTokensAtPunctuationBoundaries() {
        String[] statements = {"EXEC(dbo.authenticate)", "EXECUTE('SELECT 1')", "EXEC[dbo].[authenticate] MySecret",
                "EXEC/**/dbo.authenticate MySecret", "EXEC-- comment\ndbo.authenticate MySecret",
                "SELECT 1;EXEC dbo.authenticate MySecret", "BEGIN;EXECUTE dbo.authenticate MySecret;END",
                "SELECT 1; EXEC;", "SELECT 1; EXECUTE", "EXEC", "EXECUTE"};
        for (String statement : statements) {
            assertNull(SqlStatementSanitizer.mask(statement));
        }
    }

    @Test
    void rejectsExecuteAfterEscapedQuotedTokens() {
        String[] statements = {"SELECT 'it''s EXEC'; EXEC dbo.authenticate MySecret",
                "SELECT N'it''s EXECUTE'; EXECUTE dbo.authenticate MySecret",
                "SELECT [escaped]]EXEC]; EXEC dbo.authenticate MySecret",
                "SELECT \"escaped\"\"EXECUTE\"; EXECUTE dbo.authenticate MySecret"};
        for (String statement : statements) {
            assertNull(SqlStatementSanitizer.mask(statement));
        }
    }

    @Test
    void ignoresExecuteInsideComments() {
        String lineComment = "/* EXEC dbo.authenticate MySecret */ SELECT 1; "
                + "-- EXECUTE dbo.authenticate MySecret\nSELECT 2";
        String nestedComment = "/* outer /* EXECUTE dbo.authenticate MySecret */ "
                + "EXEC dbo.authenticate MySecret */ SELECT 1";
        assertEquals("SELECT ?; SELECT ?", SqlStatementSanitizer.mask(lineComment));
        assertEquals("SELECT ?", SqlStatementSanitizer.mask(nestedComment));
    }

    @Test
    void masksExecuteInsideQuotedStrings() {
        String sql = "SELECT 'EXEC dbo.authenticate MySecret', N'it''s EXECUTE MySecret', \"EXECUTE MySecret\"";
        assertEquals("SELECT ?, ?, ?", SqlStatementSanitizer.mask(sql));
    }

    @Test
    void preservesBracketIdentifiersAndMasksDoubleQuotedTokens() {
        String sql = "SELECT [EXEC], [EXECUTE], [escaped]]EXEC], \"EXEC\", "
                + "\"escaped\"\"EXECUTE\" FROM [dbo].[EXECUTE]";
        String expected = "SELECT [EXEC], [EXECUTE], [escaped]]EXEC], ?, ? FROM [dbo].[EXECUTE]";
        assertEquals(expected, SqlStatementSanitizer.mask(sql));
    }

    @Test
    void preservesNonKeywordIdentifierBoundaries() {
        String sql = "SELECT executor, executeMore, preEXEC, preEXECUTE, EXEC1, EXECUTE2, EXEC_name, EXECUTE_name, "
                + "EXEC$task, EXECUTE$task, EXEC#task, EXECUTE#task, @EXEC, @@EXECUTE, #EXEC, ##EXECUTE, "
                + "_EXEC, $EXECUTE, \u00e9EXEC, EXECUTE\u00e9 FROM execution_log";
        assertEquals(sql, SqlStatementSanitizer.mask(sql));
    }

    @Test
    void rejectsMalformedQuotedTokensAndComments() {
        String[] statements = {"SELECT 'EXEC MySecret", "SELECT N'EXECUTE MySecret", "SELECT \"EXEC MySecret",
                "SELECT [EXECUTE MySecret", "SELECT [escaped]]EXEC MySecret", "SELECT \"escaped\"\"EXEC MySecret",
                "SELECT 1; /* EXEC MySecret", "SELECT 1; /* outer /* nested */ EXECUTE MySecret"};
        for (String statement : statements) {
            assertNull(SqlStatementSanitizer.mask(statement));
        }
    }

    @Test
    void preservesLiteralMaskingInOrdinaryBatches() {
        String sql = "SELECT 'secret', N'secret', 42, .5, 0xAB; SELECT [value1] FROM table1 WHERE id = 1e-3";
        assertEquals("SELECT ?, ?, ?, ?, ?; SELECT [value1] FROM table1 WHERE id = ?", SqlStatementSanitizer.mask(sql));
    }

    @Test
    void failsClosedForEmptyAndOversizedInputOrOutput() {
        assertNull(SqlStatementSanitizer.mask(null));
        assertNull(SqlStatementSanitizer.mask(""));
        assertNull(SqlStatementSanitizer.mask(" \t\r\n"));
        assertNull(SqlStatementSanitizer.mask("/* EXEC */ -- EXECUTE"));
        assertNull(SqlStatementSanitizer.mask(new String(new char[16385]).replace('\0', 'a')));
        assertNull(SqlStatementSanitizer.mask("SELECT " + new String(new char[4096]).replace('\0', 'a')));
    }
}
