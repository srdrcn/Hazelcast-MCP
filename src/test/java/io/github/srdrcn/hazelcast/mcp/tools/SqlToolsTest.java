package io.github.srdrcn.hazelcast.mcp.tools;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.sql.SqlExpectedResultType;
import com.hazelcast.sql.SqlResult;
import com.hazelcast.sql.SqlRowMetadata;
import com.hazelcast.sql.SqlService;
import com.hazelcast.sql.SqlStatement;
import io.github.srdrcn.hazelcast.mcp.access.AccessController;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class SqlToolsTest {

    private HazelcastInstance client;
    private SqlService sql;

    @BeforeEach
    void setUp() {
        client = mock(HazelcastInstance.class);
        sql = mock(SqlService.class);
        when(client.getSql()).thenReturn(sql);
        SqlResult rows = mock(SqlResult.class);
        when(rows.updateCount()).thenReturn(-1L);
        SqlRowMetadata metadata = mock(SqlRowMetadata.class);
        when(metadata.getColumnCount()).thenReturn(0);
        when(rows.getRowMetadata()).thenReturn(metadata);
        when(rows.iterator()).thenReturn(Collections.emptyIterator());
        when(sql.execute(any(SqlStatement.class))).thenReturn(rows);
        when(sql.execute(anyString())).thenReturn(rows);
    }

    private List<SyncToolSpecification> tools(boolean write, boolean sqlEnabled) {
        McpServerConfig.AccessConfig access = new McpServerConfig.AccessConfig();
        access.getOperations().setWrite(write);
        access.getOperations().setSql(sqlEnabled);
        return new SqlTools(client, new AccessController(access, "core")).getToolSpecifications();
    }

    private static CallToolResult call(List<SyncToolSpecification> specs, String name, Map<String, Object> args) {
        return specs.stream().filter(s -> s.tool().name().equals(name)).findFirst().orElseThrow()
                .callHandler().apply(null, new CallToolRequest(name, args));
    }

    private static String text(CallToolResult result) {
        return ((TextContent) result.content().get(0)).text();
    }

    @Test
    void fourToolsRegistered() {
        assertEquals(List.of("sql_execute", "sql_create_mapping", "sql_drop_mapping", "sql_show_mappings"),
                tools(false, true).stream().map(s -> s.tool().name()).toList());
    }

    @Test
    void readOnlyModeRunsSelectAndTellsTheEngineToExpectRows() {
        CallToolResult result = call(tools(false, true), "sql_execute",
                Map.of("query", "SELECT * FROM orders WHERE id = ?", "params", List.of(7)));

        assertFalse(result.isError(), text(result));
        ArgumentCaptor<SqlStatement> statement = ArgumentCaptor.forClass(SqlStatement.class);
        verify(sql).execute(statement.capture());
        assertEquals("SELECT * FROM orders WHERE id = ?", statement.getValue().getSql());
        assertEquals(List.of(7), statement.getValue().getParameters());
        assertEquals(SqlExpectedResultType.ROWS, statement.getValue().getExpectedResultType(),
                "second line of defence: the member rejects anything that does not produce rows");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "INSERT INTO orders VALUES (1, 2)",
            "UPDATE orders SET amount = 0",
            "DELETE FROM orders",
            "SINK INTO orders VALUES (1, 2)",
            "CREATE MAPPING orders TYPE IMap",
            "DROP MAPPING orders",
            "CREATE JOB j AS SINK INTO orders SELECT * FROM src",
            "/* SELECT */ DELETE FROM orders",
            "SELECT 1; DELETE FROM orders",
            "SHOW MAPPINGS",
    })
    void readOnlyModeRejectsEverythingButSelectWithoutContactingTheCluster(String query) {
        CallToolResult result = call(tools(false, true), "sql_execute", Map.of("query", query));

        assertTrue(result.isError());
        assertTrue(text(result).contains("Only SELECT statements are allowed"), text(result));
        assertTrue(text(result).contains("cluster 'core'"), text(result));
        verifyNoInteractions(sql);
    }

    @Test
    void withWritesEnabledStatementsAreNotRestricted() {
        CallToolResult result = call(tools(true, true), "sql_execute", Map.of("query", "DELETE FROM orders"));

        assertFalse(result.isError(), text(result));
        ArgumentCaptor<SqlStatement> statement = ArgumentCaptor.forClass(SqlStatement.class);
        verify(sql).execute(statement.capture());
        assertEquals(SqlExpectedResultType.ANY, statement.getValue().getExpectedResultType());
    }

    @Test
    void mappingDdlNeedsWriteAccess() {
        CallToolResult create = call(tools(false, true), "sql_create_mapping", Map.of(
                "mappingName", "orders", "mapName", "orders", "keyFormat", "varchar", "valueFormat", "json"));
        CallToolResult drop = call(tools(false, true), "sql_drop_mapping", Map.of("mappingName", "orders"));

        assertTrue(create.isError());
        assertTrue(text(create).contains("CREATE MAPPING"), text(create));
        assertTrue(drop.isError());
        verifyNoInteractions(sql);
    }

    @Test
    void showMappingsWorksReadOnly() {
        CallToolResult result = call(tools(false, true), "sql_show_mappings", Map.of());

        assertFalse(result.isError(), text(result));
        verify(sql).execute("SHOW MAPPINGS");
    }

    @Test
    void sqlCanBeSwitchedOffEntirely() {
        List<SyncToolSpecification> specs = tools(true, false);

        assertTrue(call(specs, "sql_execute", Map.of("query", "SELECT 1")).isError());
        assertTrue(text(call(specs, "sql_show_mappings", Map.of())).contains("SQL operations are disabled"));
        verify(client, never()).getSql();
    }
}
