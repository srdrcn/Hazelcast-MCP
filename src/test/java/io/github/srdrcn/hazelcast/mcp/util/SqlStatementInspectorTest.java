package io.github.srdrcn.hazelcast.mcp.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class SqlStatementInspectorTest {

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT * FROM orders",
            "select __key from orders where amount > ?",
            "   \n\t SELECT 1",
            "-- how many?\nSELECT COUNT(*) FROM orders",
            "/* note */ SELECT 1",
            "(SELECT 1)",
            "SELECT * FROM t WHERE note = 'a;b -- not a comment'",
            "SELECT * FROM t WHERE note = 'it''s; fine'",
            "SELECT \"weird;name\" FROM t",
            "SELECT 1;",
            "SELECT 1 ; -- trailing comment\n  ",
    })
    void singleSelectStatementsAreAccepted(String sql) {
        assertTrue(SqlStatementInspector.isSingleSelect(sql), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "INSERT INTO orders VALUES (1, 2)",
            "UPDATE orders SET amount = 0",
            "DELETE FROM orders",
            "SINK INTO orders VALUES (1, 2)",
            "CREATE MAPPING orders TYPE IMap OPTIONS ('keyFormat'='varchar','valueFormat'='json')",
            "CREATE OR REPLACE MAPPING orders TYPE IMap",
            "DROP MAPPING orders",
            "CREATE JOB j AS SINK INTO orders SELECT * FROM src",
            "ALTER JOB j SUSPEND",
            "CREATE INDEX idx ON orders (amount)",
            "SHOW MAPPINGS",
            "EXPLAIN SELECT 1",
            "/* SELECT */ DELETE FROM orders",
            "-- SELECT\nDELETE FROM orders",
            "  (  DELETE FROM orders)",
            "SELECT 1; DELETE FROM orders",
            "SELECT 1;\n-- c\nDROP MAPPING orders",
            "SELECTED",
            "",
            "   ",
            ";",
    })
    void everythingElseIsRejected(String sql) {
        assertFalse(SqlStatementInspector.isSingleSelect(sql), sql);
    }

    @Test
    void nullIsNotASelect() {
        assertFalse(SqlStatementInspector.isSingleSelect(null));
        assertEquals("", SqlStatementInspector.firstKeyword(null));
    }

    @Test
    void firstKeywordIsUpperCasedAndIgnoresCommentsAndParentheses() {
        assertEquals("SELECT", SqlStatementInspector.firstKeyword("  /* x */ ( select 1 )"));
        assertEquals("SINK", SqlStatementInspector.firstKeyword("sink into t values (1)"));
        assertEquals("CREATE", SqlStatementInspector.firstKeyword("-- c\ncreate mapping m"));
        assertEquals("", SqlStatementInspector.firstKeyword("123"));
    }

    @Test
    void semicolonsInsideLiteralsOrCommentsDoNotSplitStatements() {
        assertFalse(SqlStatementInspector.hasSecondStatement("SELECT ';' FROM t -- ; x"));
        assertFalse(SqlStatementInspector.hasSecondStatement("SELECT 1 /* ; DELETE */"));
        assertTrue(SqlStatementInspector.hasSecondStatement("SELECT 1; SELECT 2"));
    }
}
