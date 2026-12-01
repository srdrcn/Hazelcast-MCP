package io.github.srdrcn.hazelcast.mcp.integration;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastJsonValue;
import com.hazelcast.sql.SqlExpectedResultType;
import com.hazelcast.sql.SqlResult;
import com.hazelcast.sql.SqlStatement;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.tools.ClusterToolRouter;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.assertError;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.assertOk;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.call;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.cluster;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Read-only is the default and is enforced per cluster: here the 5.3 cluster uses the default
 * access rules while the current cluster has writes switched on explicitly.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ReadOnlyModeIntegrationTest {

    private static final String MAP = "ro_accounts";

    private ClusterRegistry registry;
    private List<SyncToolSpecification> tools;
    private HazelcastInstance legacy;
    private HazelcastInstance current;

    @BeforeAll
    void setUp() {
        McpServerConfig.AccessConfig untouchedDefaults = new McpServerConfig.AccessConfig();
        McpServerConfig.AccessConfig writable = new McpServerConfig.AccessConfig();
        writable.getOperations().setWrite(true);

        registry = new ClusterRegistry(List.of(
                cluster("legacy", TestClusters.LEGACY, untouchedDefaults),
                cluster("current", TestClusters.CURRENT, writable)));
        tools = new ClusterToolRouter(registry).getToolSpecifications();
        legacy = registry.resolve("legacy").getClient();
        current = registry.resolve("current").getClient();

        // Seed both clusters directly (not through the tools) and give SQL something to query.
        for (HazelcastInstance client : List.of(legacy, current)) {
            client.getMap(MAP).clear();
            client.getMap(MAP).put("acc-1", new HazelcastJsonValue("{\"owner\":\"alice\",\"balance\":100}"));
            client.getMap(MAP).put("acc-2", new HazelcastJsonValue("{\"owner\":\"bob\",\"balance\":250}"));
            try (SqlResult ignored = client.getSql().execute("CREATE OR REPLACE MAPPING " + MAP
                    + " (__key VARCHAR, owner VARCHAR, balance INT) TYPE IMap "
                    + "OPTIONS ('keyFormat'='varchar', 'valueFormat'='json-flat')")) {
                // mapping created
            }
        }
    }

    @AfterAll
    void tearDown() {
        registry.close();
    }

    private void assertLegacyUntouched() {
        assertEquals(2, legacy.getMap(MAP).size());
        assertEquals("{\"owner\":\"alice\",\"balance\":100}", legacy.getMap(MAP).get("acc-1").toString());
    }

    @Test
    void readsWorkOnTheReadOnlyCluster() {
        assertTrue(assertOk(call(tools, "map_get", Map.of("cluster", "legacy", "mapName", MAP, "key", "acc-1"))).contains("alice"));
        assertTrue(assertOk(call(tools, "map_size", Map.of("cluster", "legacy", "mapName", MAP))).contains("2"));
        assertTrue(assertOk(call(tools, "map_keys", Map.of("cluster", "legacy", "mapName", MAP))).contains("acc-2"));
        assertOk(call(tools, "list_structures", Map.of("cluster", "legacy")));
    }

    @Test
    void everyMapWriteIsRefusedAndNothingChanges() {
        Map<String, Map<String, Object>> writes = Map.of(
                "map_put", Map.of("mapName", MAP, "key", "acc-1", "value", Map.of("owner", "mallory", "balance", 0)),
                "map_delete", Map.of("mapName", MAP, "key", "acc-1"),
                "map_put_all", Map.of("mapName", MAP, "entries", List.of(Map.of("key", "acc-3", "value", 1))),
                "map_put_if_absent", Map.of("mapName", MAP, "key", "acc-3", "value", 1),
                "map_replace", Map.of("mapName", MAP, "key", "acc-1", "value", Map.of("owner", "mallory")),
                "map_clear", Map.of("mapName", MAP, "confirm", true));

        writes.forEach((tool, args) -> {
            java.util.HashMap<String, Object> withCluster = new java.util.HashMap<>(args);
            withCluster.put("cluster", "legacy");
            String error = assertError(call(tools, tool, withCluster));
            assertTrue(error.contains("Write operations are disabled for cluster 'legacy'"), tool + ": " + error);
        });
        assertLegacyUntouched();
    }

    @Test
    void writesToOtherStructureTypesAreRefused() {
        Map<String, Map<String, Object>> writes = Map.ofEntries(
                Map.entry("queue_offer", Map.of("queueName", "ro-q", "value", "x")),
                Map.entry("queue_poll", Map.of("queueName", "ro-q")),
                Map.entry("queue_drain", Map.of("queueName", "ro-q")),
                Map.entry("queue_clear", Map.of("queueName", "ro-q", "confirm", true)),
                Map.entry("list_add", Map.of("listName", "ro-l", "value", "x")),
                Map.entry("list_remove", Map.of("listName", "ro-l", "index", 0)),
                Map.entry("set_add", Map.of("setName", "ro-s", "value", "x")),
                Map.entry("set_remove", Map.of("setName", "ro-s", "value", "x")),
                Map.entry("multimap_put", Map.of("multiMapName", "ro-mm", "key", "k", "value", "x")),
                Map.entry("multimap_remove", Map.of("multiMapName", "ro-mm", "key", "k")),
                Map.entry("topic_publish", Map.of("topicName", "ro-t", "message", "x")),
                Map.entry("ringbuffer_add", Map.of("ringbufferName", "ro-rb", "value", "x")));

        writes.forEach((tool, args) -> {
            java.util.HashMap<String, Object> withCluster = new java.util.HashMap<>(args);
            withCluster.put("cluster", "legacy");
            String error = assertError(call(tools, tool, withCluster));
            assertTrue(error.contains("Write operations are disabled for cluster 'legacy'"), tool + ": " + error);
        });
        assertEquals(0, legacy.getQueue("ro-q").size());
        assertEquals(0, legacy.getList("ro-l").size());
        assertEquals(0, legacy.getSet("ro-s").size());
        assertEquals(0, legacy.getMultiMap("ro-mm").size());
        assertEquals(0, legacy.getRingbuffer("ro-rb").size());
    }

    @Test
    void sqlSelectWorksOnTheReadOnlyCluster() {
        String rows = assertOk(call(tools, "sql_execute", Map.of("cluster", "legacy",
                "query", "SELECT owner, balance FROM " + MAP + " WHERE balance > ? ORDER BY balance", "params", List.of(150))));
        assertTrue(rows.contains("\"rowCount\":1"), rows);
        assertTrue(rows.contains("bob"), rows);
        assertTrue(assertOk(call(tools, "sql_show_mappings", Map.of("cluster", "legacy"))).contains(MAP));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "INSERT INTO ro_accounts (__key, owner, balance) VALUES ('acc-9', 'mallory', 1)",
            "SINK INTO ro_accounts (__key, owner, balance) VALUES ('acc-1', 'mallory', 0)",
            "UPDATE ro_accounts SET balance = 0",
            "DELETE FROM ro_accounts",
            "DROP MAPPING ro_accounts",
            "CREATE MAPPING ro_evil TYPE IMap OPTIONS ('keyFormat'='varchar','valueFormat'='json')",
            "/* SELECT */ DELETE FROM ro_accounts",
            "SELECT * FROM ro_accounts; DELETE FROM ro_accounts",
    })
    void sqlThatIsNotASelectIsRefusedOnTheReadOnlyCluster(String statement) {
        String error = assertError(call(tools, "sql_execute", Map.of("cluster", "legacy", "query", statement)));

        assertTrue(error.contains("Only SELECT statements are allowed"), error);
        assertLegacyUntouched();
        assertTrue(assertOk(call(tools, "sql_show_mappings", Map.of("cluster", "legacy"))).contains(MAP), "mapping still there");
    }

    @Test
    void mappingToolsAreRefusedOnTheReadOnlyCluster() {
        assertError(call(tools, "sql_create_mapping", Map.of("cluster", "legacy",
                "mappingName", "ro_evil", "mapName", "ro_evil", "keyFormat", "varchar", "valueFormat", "json")));
        assertError(call(tools, "sql_drop_mapping", Map.of("cluster", "legacy", "mappingName", MAP)));

        String mappings = assertOk(call(tools, "sql_show_mappings", Map.of("cluster", "legacy")));
        assertTrue(mappings.contains(MAP), mappings);
        assertFalse(mappings.contains("ro_evil"), mappings);
    }

    /**
     * The second line of defence used in read-only mode, checked on both member versions: a
     * statement that is told to produce rows is refused by the member before it changes anything.
     */
    @Test
    void membersRefuseDataChangingStatementsThatMustProduceRows() {
        for (HazelcastInstance client : List.of(legacy, current)) {
            for (String dml : List.of("DELETE FROM " + MAP, "UPDATE " + MAP + " SET balance = 0",
                    "SINK INTO " + MAP + " (__key, owner, balance) VALUES ('acc-1', 'mallory', 0)")) {
                SqlStatement statement = new SqlStatement(dml).setExpectedResultType(SqlExpectedResultType.ROWS);
                assertThrows(RuntimeException.class, () -> {
                    try (SqlResult result = client.getSql().execute(statement)) {
                        result.iterator().hasNext();
                    }
                }, dml);
            }
            assertEquals(2, client.getMap(MAP).size());
            assertEquals("{\"owner\":\"alice\",\"balance\":100}", client.getMap(MAP).get("acc-1").toString());
        }
    }

    @Test
    void theSameCallsSucceedOnTheClusterWhereWritesAreEnabled() {
        assertOk(call(tools, "map_put", Map.of("cluster", "current", "mapName", MAP, "key", "acc-3",
                "value", Map.of("owner", "carol", "balance", 5))));
        assertOk(call(tools, "queue_offer", Map.of("cluster", "current", "queueName", "rw-q", "value", "x")));
        assertOk(call(tools, "sql_execute", Map.of("cluster", "current",
                "query", "DELETE FROM " + MAP + " WHERE __key = 'acc-3'")));

        assertEquals(2, current.getMap(MAP).size());
        assertEquals(1, current.getQueue("rw-q").size());
        // 'clear' stays off unless it is enabled as well
        String clear = assertError(call(tools, "map_clear", Map.of("cluster", "current", "mapName", MAP, "confirm", true)));
        assertTrue(clear.contains("clear"), clear);
        assertEquals(2, current.getMap(MAP).size());
        assertLegacyUntouched();
    }
}
