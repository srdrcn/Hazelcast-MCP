package io.github.srdrcn.hazelcast.mcp.tools;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import io.github.srdrcn.hazelcast.mcp.connection.ClientConfigFactoryTest;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFactory;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnectionTest;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ClusterToolRouterTest {

    /** Remembers which mock client was created for which Hazelcast cluster name. */
    private final Map<String, HazelcastInstance> clientsByClusterName = new HashMap<>();
    private final ClusterConnectionTest.FakeFactory fake = new ClusterConnectionTest.FakeFactory();
    private ClusterRegistry registry;

    @AfterEach
    void tearDown() {
        if (registry != null) {
            registry.close();
        }
    }

    private static ClusterSettings cluster(String id) {
        return ClientConfigFactoryTest.settings(id, "", Secret.none(), Secret.none(), TlsSettings.disabled());
    }

    private List<SyncToolSpecification> routerFor(String... ids) {
        ClientFactory factory = config -> {
            if (config.getClusterName().startsWith("down")) {
                throw new IllegalStateException("Unable to connect to any cluster.");
            }
            HazelcastInstance client = fake.create(config);
            IMap<Object, Object> map = mock(IMap.class);
            when(map.size()).thenReturn(config.getClusterName().length());
            when(client.getMap(anyString())).thenReturn(map);
            clientsByClusterName.put(config.getClusterName(), client);
            return client;
        };
        registry = new ClusterRegistry(List.of(ids).stream().map(ClusterToolRouterTest::cluster).toList(),
                ClusterConnectionTest.COMMUNITY, factory);
        return new ClusterToolRouter(registry).getToolSpecifications();
    }

    private static SyncToolSpecification tool(List<SyncToolSpecification> specs, String name) {
        return specs.stream().filter(s -> s.tool().name().equals(name)).findFirst().orElseThrow();
    }

    private static CallToolResult call(List<SyncToolSpecification> specs, String name, Map<String, Object> args) {
        return tool(specs, name).callHandler().apply(null, new CallToolRequest(name, args));
    }

    private static String text(CallToolResult result) {
        return ((TextContent) result.content().get(0)).text();
    }

    @Test
    void everyToolIsExposedOnceWhateverTheNumberOfClusters() {
        List<SyncToolSpecification> single = routerFor("only");
        registry.close();
        List<SyncToolSpecification> triple = routerFor("a", "b", "c");

        assertEquals(57, single.size());
        assertEquals(57, triple.size());
        assertEquals(57, triple.stream().map(s -> s.tool().name()).distinct().count());
    }

    @Test
    void withOneClusterTheParameterIsOptional() {
        List<SyncToolSpecification> specs = routerFor("only");

        for (SyncToolSpecification spec : specs) {
            assertTrue(spec.tool().inputSchema().properties().containsKey("cluster"), spec.tool().name());
            assertFalse(spec.tool().inputSchema().required().contains("cluster"), spec.tool().name());
        }
        // the tool's own required arguments are untouched
        assertEquals(List.of("mapName", "key"), tool(specs, "map_get").tool().inputSchema().required());

        assertFalse(call(specs, "map_size", Map.of("mapName", "m")).isError());
        assertFalse(call(specs, "map_size", Map.of("mapName", "m", "cluster", "only")).isError());
    }

    @Test
    void withSeveralClustersTheParameterIsRequiredAndListsTheIds() {
        List<SyncToolSpecification> specs = routerFor("core", "cache");

        for (SyncToolSpecification spec : specs) {
            assertTrue(spec.tool().inputSchema().required().contains("cluster"), spec.tool().name());
            @SuppressWarnings("unchecked")
            Map<String, Object> property = (Map<String, Object>) spec.tool().inputSchema().properties().get("cluster");
            assertEquals(List.of("core", "cache"), property.get("enum"), spec.tool().name());
        }
        assertEquals(List.of("cluster", "mapName", "key"), tool(specs, "map_get").tool().inputSchema().required());

        CallToolResult missing = call(specs, "map_size", Map.of("mapName", "m"));
        assertTrue(missing.isError());
        assertTrue(text(missing).contains("'cluster' is required"), text(missing));
        assertTrue(text(missing).contains("core, cache"), text(missing));
    }

    @Test
    void unknownClusterIdListsTheAvailableOnes() {
        List<SyncToolSpecification> specs = routerFor("core", "cache");

        CallToolResult result = call(specs, "map_size", Map.of("mapName", "m", "cluster", "prod"));

        assertTrue(result.isError());
        assertTrue(text(result).contains("Unknown cluster 'prod'"), text(result));
        assertTrue(text(result).contains("Available cluster ids: core, cache"), text(result));
        assertTrue(clientsByClusterName.isEmpty(), "no cluster may be contacted for an unknown id");
    }

    @Test
    void callsReachOnlyTheRequestedCluster() {
        List<SyncToolSpecification> specs = routerFor("core", "cache");

        CallToolResult onCache = call(specs, "map_size", Map.of("mapName", "orders", "cluster", "cache"));

        assertFalse(onCache.isError(), text(onCache));
        // the fake map reports the length of the Hazelcast cluster name as its size: "cache-name" -> 10
        assertTrue(text(onCache).contains("10 entries"), text(onCache));
        verify(clientsByClusterName.get("cache-name")).getMap("orders");
        assertNull(clientsByClusterName.get("core-name"), "the other cluster was not even connected");

        CallToolResult onCore = call(specs, "map_size", Map.of("mapName", "orders", "cluster", "core"));
        assertTrue(text(onCore).contains("9 entries"), text(onCore));
        verify(clientsByClusterName.get("core-name")).getMap("orders");
    }

    @Test
    void anUnreachableClusterYieldsAnErrorWhileTheOthersKeepWorking() {
        List<SyncToolSpecification> specs = routerFor("core", "down");

        CallToolResult down = call(specs, "map_size", Map.of("mapName", "m", "cluster", "down"));
        CallToolResult core = call(specs, "map_size", Map.of("mapName", "m", "cluster", "core"));

        assertTrue(down.isError());
        assertTrue(text(down).contains("Cluster 'down' is not available"), text(down));
        assertFalse(core.isError(), text(core));
    }

    @Test
    void aNonStringClusterArgumentIsRejected() {
        List<SyncToolSpecification> specs = routerFor("core", "cache");

        CallToolResult result = call(specs, "map_size", Map.of("mapName", "m", "cluster", 42));

        assertTrue(result.isError());
        assertTrue(text(result).contains("must be a string"), text(result));
    }

    @Test
    void perClusterAccessRulesAreApplied() {
        ClusterSettings open = cluster("open");
        open.access().getOperations().setWrite(true);
        ClusterSettings readOnly = cluster("readonly");
        readOnly.access().getOperations().setWrite(false);
        registry = new ClusterRegistry(List.of(open, readOnly), ClusterConnectionTest.COMMUNITY, config -> {
            HazelcastInstance client = fake.create(config);
            when(client.getMap(anyString())).thenReturn(mock(IMap.class));
            clientsByClusterName.put(config.getClusterName(), client);
            return client;
        });
        List<SyncToolSpecification> specs = new ClusterToolRouter(registry).getToolSpecifications();

        CallToolResult allowed = call(specs, "map_put", Map.of("mapName", "m", "key", "k", "value", 1, "cluster", "open"));
        CallToolResult denied = call(specs, "map_put", Map.of("mapName", "m", "key", "k", "value", 1, "cluster", "readonly"));

        assertFalse(allowed.isError(), text(allowed));
        assertTrue(denied.isError());
        assertTrue(text(denied).contains("Write operations are disabled"), text(denied));
        verify(clientsByClusterName.get("readonly-name"), never()).getMap(anyString());
    }

    @Test
    void missingArgumentsObjectIsTolerated() {
        List<SyncToolSpecification> specs = routerFor("only");

        CallToolResult result = tool(specs, "list_structures").callHandler()
                .apply(null, new CallToolRequest("list_structures", null));

        assertNotNull(result);
        assertFalse(text(result).contains("NullPointerException"), text(result));
    }
}
