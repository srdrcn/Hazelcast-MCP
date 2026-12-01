package io.github.srdrcn.hazelcast.mcp.audit;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import io.github.srdrcn.hazelcast.mcp.connection.ClientConfigFactoryTest;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFactory;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnectionTest;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.tools.ClusterInfoTools;
import io.github.srdrcn.hazelcast.mcp.tools.ClusterToolRouter;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AuditLoggerTest {

    @ParameterizedTest
    @CsvSource({
            "map_get,            mapName,        customers, map:customers",
            "map_clear,          mapName,        customers, map:customers",
            "queue_offer,        queueName,      jobs,      queue:jobs",
            "list_add,           listName,       watch,     list:watch",
            "set_contains,       setName,        tags,      set:tags",
            "multimap_put,       multiMapName,   roles,     multimap:roles",
            "topic_publish,      topicName,      alerts,    topic:alerts",
            "ringbuffer_add,     ringbufferName, events,    ringbuffer:events",
            "atomic_increment,   name,           hits,      atomic:hits",
            "vector_search,      collectionName, docs,      vector:docs",
            "sql_create_mapping, mappingName,    orders,    mapping:orders",
            "sql_drop_mapping,   mappingName,    orders,    mapping:orders",
    })
    void targetIsTheAddressedStructure(String tool, String argument, String value, String expected) {
        assertEquals(expected, AuditLogger.target(tool, Map.of(argument, value, "key", "secret-key", "value", "secret-value")));
    }

    @Test
    void sqlTargetIsTheStatementTypeNeverTheText() {
        assertEquals("sql:SELECT", AuditLogger.target("sql_execute",
                Map.of("query", "SELECT * FROM customers WHERE iban = 'TR00 0000'")));
        assertEquals("sql:DELETE", AuditLogger.target("sql_execute", Map.of("query", "/* x */ delete from t")));
        assertEquals("sql:?", AuditLogger.target("sql_execute", Map.of()));
        assertEquals("sql:mappings", AuditLogger.target("sql_show_mappings", Map.of()));
        assertEquals("-", AuditLogger.target("list_structures", Map.of("type", "IMap")));
        assertEquals("map:?", AuditLogger.target("map_get", Map.of("key", "k")));
    }

    @Test
    void valuesCannotForgeOrBreakARecord() {
        assertEquals("plain-name_1.2:x", AuditLogger.encode("plain-name_1.2:x"));
        assertEquals("\"two words\"", AuditLogger.encode("two words"));
        assertEquals("\"a=b\"", AuditLogger.encode("a=b"));
        assertEquals("\"x?AUDIT tool=fake\"", AuditLogger.encode("x\nAUDIT tool=fake"));
        assertEquals("\"q\\\"uote\"", AuditLogger.encode("q\"uote"));
        assertEquals("-", AuditLogger.encode(""));
        assertEquals("-", AuditLogger.encode(null));
        assertTrue(AuditLogger.encode("x".repeat(500)).length() < 140);
    }

    private static ClusterSettings cluster(String id) {
        return ClientConfigFactoryTest.settings(id, "", Secret.none(), Secret.none(), TlsSettings.disabled());
    }

    @Test
    void everyToolCallLeavesOneRecordWithClusterToolTargetAndOutcome() {
        ClusterConnectionTest.FakeFactory fake = new ClusterConnectionTest.FakeFactory();
        ClientFactory factory = config -> {
            if (config.getClusterName().startsWith("down")) {
                throw new IllegalStateException("Unable to connect to any cluster.");
            }
            HazelcastInstance client = fake.create(config);
            IMap<Object, Object> map = mock(IMap.class);
            when(map.get("iban-TR00")).thenReturn("VERY-PRIVATE-VALUE");
            when(client.getMap(anyString())).thenReturn(map);
            return client;
        };
        try (ClusterRegistry registry = new ClusterRegistry(List.of(cluster("core"), cluster("down")),
                ClusterConnectionTest.COMMUNITY, factory);
             LogCapture audit = LogCapture.of(AuditLogger.LOGGER_NAME)) {
            List<SyncToolSpecification> tools = new java.util.ArrayList<>(new ClusterToolRouter(registry).getToolSpecifications());
            tools.addAll(new ClusterInfoTools(registry).getToolSpecifications());

            call(tools, "map_get", Map.of("cluster", "core", "mapName", "customers", "key", "iban-TR00"));
            call(tools, "map_put", Map.of("cluster", "core", "mapName", "customers", "key", "iban-TR00", "value", "NEW-PRIVATE-VALUE"));
            call(tools, "map_size", Map.of("cluster", "down", "mapName", "customers"));
            call(tools, "map_size", Map.of("cluster", "nope", "mapName", "customers"));
            call(tools, "map_size", Map.of("mapName", "customers"));
            call(tools, "sql_execute", Map.of("cluster", "core", "query", "DELETE FROM customers WHERE iban = 'TR00'"));
            call(tools, "list_clusters", Map.of());

            List<String> lines = audit.messages();
            assertEquals(7, lines.size(), lines.toString());
            assertTrue(lines.get(0).startsWith("AUDIT tool=map_get cluster=core target=map:customers outcome=ok durationMs="), lines.get(0));
            assertTrue(lines.get(1).startsWith("AUDIT tool=map_put cluster=core target=map:customers outcome=error durationMs="),
                    "denied by the read-only default: " + lines.get(1));
            assertTrue(lines.get(2).startsWith("AUDIT tool=map_size cluster=down target=map:customers outcome=rejected reason=cluster_unavailable"), lines.get(2));
            assertTrue(lines.get(3).startsWith("AUDIT tool=map_size cluster=nope target=map:customers outcome=rejected reason=unknown_cluster"), lines.get(3));
            assertTrue(lines.get(4).startsWith("AUDIT tool=map_size cluster=- target=map:customers outcome=rejected reason=unknown_cluster"), lines.get(4));
            assertTrue(lines.get(5).startsWith("AUDIT tool=sql_execute cluster=core target=sql:DELETE outcome=error"), lines.get(5));
            assertTrue(lines.get(6).startsWith("AUDIT tool=list_clusters cluster=- target=- outcome=ok"), lines.get(6));

            String everything = String.join("\n", lines);
            assertFalse(everything.contains("iban-TR00"), "keys are not logged");
            assertFalse(everything.contains("PRIVATE-VALUE"), "values are not logged");
            assertFalse(everything.contains("WHERE"), "SQL text is not logged");
        }
    }

    private static void call(List<SyncToolSpecification> tools, String name, Map<String, Object> args) {
        tools.stream().filter(s -> s.tool().name().equals(name)).findFirst().orElseThrow()
                .callHandler().apply(null, new CallToolRequest(name, args));
    }
}
