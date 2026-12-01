package io.github.srdrcn.hazelcast.mcp.integration;

import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.tools.ClusterToolRouter;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;

import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.assertError;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.assertOk;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.call;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.cluster;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One server, two clusters of different versions (5.3 and current) connected at the same time:
 * the {@code cluster} argument must send each call to the right one.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MultiClusterRoutingIntegrationTest {

    private ClusterRegistry registry;
    private List<SyncToolSpecification> tools;

    private static McpServerConfig.AccessConfig writable() {
        McpServerConfig.AccessConfig access = new McpServerConfig.AccessConfig();
        access.getOperations().setWrite(true);
        return access;
    }

    @BeforeAll
    void setUp() {
        registry = new ClusterRegistry(List.of(
                cluster("legacy", TestClusters.LEGACY, writable()),
                cluster("current", TestClusters.CURRENT, writable())));
        tools = new ClusterToolRouter(registry).getToolSpecifications();
    }

    @AfterAll
    void tearDown() {
        registry.close();
    }

    @Test
    void connectsToBothClustersOnDemand() {
        // nothing was connected in setUp(): the first routed call to each cluster establishes it
        assertOk(call(tools, "map_size", Map.of("cluster", "legacy", "mapName", "routing-connect")));
        assertOk(call(tools, "map_size", Map.of("cluster", "current", "mapName", "routing-connect")));

        assertTrue(registry.resolve("legacy").isConnected());
        assertTrue(registry.resolve("current").isConnected());
        assertTrue(registry.resolve("legacy").memberVersion().orElseThrow().toString().startsWith("5.3."));
        assertTrue(registry.resolve("current").memberVersion().orElseThrow().toString().startsWith("5.7."));
    }

    @Test
    void writesAndReadsStayOnTheAddressedCluster() {
        assertOk(call(tools, "map_put", Map.of("cluster", "legacy", "mapName", "routing", "key", "where", "value", "on-legacy")));
        assertOk(call(tools, "map_put", Map.of("cluster", "current", "mapName", "routing", "key", "where", "value", "on-current")));
        assertOk(call(tools, "map_put", Map.of("cluster", "legacy", "mapName", "routing", "key", "only-legacy", "value", 1)));

        assertTrue(assertOk(call(tools, "map_get", Map.of("cluster", "legacy", "mapName", "routing", "key", "where")))
                .contains("on-legacy"));
        assertTrue(assertOk(call(tools, "map_get", Map.of("cluster", "current", "mapName", "routing", "key", "where")))
                .contains("on-current"));

        // verified independently of the tools, straight on each member
        assertEquals(2, registry.resolve("legacy").getClient().getMap("routing").size());
        assertEquals(1, registry.resolve("current").getClient().getMap("routing").size());
        assertNull(registry.resolve("current").getClient().getMap("routing").get("only-legacy"));

        String missingOnCurrent = assertOk(call(tools, "map_get",
                Map.of("cluster", "current", "mapName", "routing", "key", "only-legacy")));
        assertTrue(missingOnCurrent.contains("not found"), missingOnCurrent);
    }

    @Test
    void otherStructureTypesAreRoutedToo() {
        assertOk(call(tools, "queue_offer", Map.of("cluster", "current", "queueName", "routing-q", "value", "job")));

        assertTrue(assertOk(call(tools, "queue_size", Map.of("cluster", "current", "queueName", "routing-q"))).contains("1"));
        assertTrue(assertOk(call(tools, "queue_size", Map.of("cluster", "legacy", "queueName", "routing-q"))).contains("0"));
    }

    @Test
    void clusterArgumentIsMandatoryWithTwoClusters() {
        String error = assertError(call(tools, "map_size", Map.of("mapName", "routing")));

        assertTrue(error.contains("'cluster' is required"), error);
        assertTrue(error.contains("legacy, current"), error);
    }

    @Test
    void unknownClusterIsRejectedWithTheListOfIds() {
        CallToolResult result = call(tools, "map_put",
                Map.of("cluster", "staging", "mapName", "routing", "key", "stray", "value", "x"));

        String error = assertError(result);
        assertTrue(error.contains("Unknown cluster 'staging'"), error);
        assertTrue(error.contains("Available cluster ids: legacy, current"), error);
        assertFalse(registry.resolve("legacy").getClient().getMap("routing").containsKey("stray"));
        assertFalse(registry.resolve("current").getClient().getMap("routing").containsKey("stray"));
    }
}
