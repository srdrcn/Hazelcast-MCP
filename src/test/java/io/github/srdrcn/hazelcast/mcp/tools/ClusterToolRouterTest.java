package io.github.srdrcn.hazelcast.mcp.tools;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.cp.CPSubsystem;
import com.hazelcast.cp.IAtomicLong;
import com.hazelcast.map.IMap;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Edition;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import io.github.srdrcn.hazelcast.mcp.connection.ClientConfigFactoryTest;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFactory;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFeatures;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnectionTest;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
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

        // 57 tools minus AtomicLong (5) and VectorCollection (4), which the Community client cannot serve
        assertEquals(48, single.size());
        assertEquals(48, triple.size());
        assertEquals(48, triple.stream().map(s -> s.tool().name()).distinct().count());
    }

    // --- capabilities -----------------------------------------------------------------------------

    /** Clusters "ee57" (Enterprise 5.7.0), "ce57" (Community 5.7.0) and "ce53" (Community 5.3.8). */
    private List<SyncToolSpecification> mixedClusters(ClientFeatures clientFeatures) {
        ClusterSettings ee57 = new ClusterSettings("ee57", "ee57-name", List.of("a:5701"), Edition.ENTERPRISE,
                "", Secret.none(), Secret.none(), TlsSettings.disabled(), new McpServerConfig.AccessConfig(),
                Duration.ofSeconds(4), Duration.ofSeconds(20));
        ClientFactory factory = config -> {
            HazelcastInstance client;
            synchronized (fake) { // connectAll() connects in parallel; the fake's version field is shared
                fake.memberVersions = new String[]{config.getClusterName().startsWith("ce53") ? "5.3.8" : "5.7.0"};
                client = fake.create(config);
            }
            CPSubsystem cp = mock(CPSubsystem.class);
            IAtomicLong counter = mock(IAtomicLong.class);
            when(counter.get()).thenReturn(7L);
            when(cp.getAtomicLong(anyString())).thenReturn(counter);
            when(client.getCPSubsystem()).thenReturn(cp);
            when(client.getMap(anyString())).thenReturn(mock(IMap.class));
            synchronized (clientsByClusterName) {
                clientsByClusterName.put(config.getClusterName(), client);
            }
            return client;
        };
        registry = new ClusterRegistry(List.of(ee57, cluster("ce57"), cluster("ce53")), clientFeatures, factory);
        registry.connectAll(Duration.ofSeconds(5));
        return new ClusterToolRouter(registry).getToolSpecifications();
    }

    @Test
    void toolsNoClusterCanServeAreNotRegistered() {
        List<String> names = mixedClusters(ClusterConnectionTest.COMMUNITY).stream().map(s -> s.tool().name()).toList();

        assertEquals(48, names.size());
        assertTrue(names.stream().noneMatch(n -> n.startsWith("atomic_")), "Community client: no CP");
        assertTrue(names.stream().noneMatch(n -> n.startsWith("vector_")), "Community client: no vector API");
        assertTrue(names.contains("map_get") && names.contains("sql_execute") && names.contains("ringbuffer_add"));
    }

    @Test
    void toolsAreRegisteredAsSoonAsOneClusterSupportsThem() {
        List<String> names = mixedClusters(ClusterConnectionTest.ENTERPRISE).stream().map(s -> s.tool().name()).toList();

        assertEquals(57, names.size());
        assertTrue(names.contains("atomic_get"));
        assertTrue(names.contains("vector_search"));
    }

    @Test
    void anUnsupportedToolCallNamesVersionAndEdition() {
        List<SyncToolSpecification> specs = mixedClusters(ClusterConnectionTest.ENTERPRISE);

        // AtomicLong: fine on Enterprise 5.7 and on Community 5.3, not on Community 5.7
        assertFalse(call(specs, "atomic_get", Map.of("cluster", "ee57", "name", "c")).isError());
        assertFalse(call(specs, "atomic_get", Map.of("cluster", "ce53", "name", "c")).isError());
        CallToolResult atomicOnCe57 = call(specs, "atomic_get", Map.of("cluster", "ce57", "name", "c"));
        assertTrue(atomicOnCe57.isError());
        assertTrue(text(atomicOnCe57).contains("'atomic_get' is not supported on cluster 'ce57'"), text(atomicOnCe57));
        assertTrue(text(atomicOnCe57).contains("Hazelcast 5.7.0, community edition"), text(atomicOnCe57));
        assertTrue(text(atomicOnCe57).contains("Enterprise-only"), text(atomicOnCe57));
        verify(clientsByClusterName.get("ce57-name"), never()).getCPSubsystem();

        // VectorCollection: Enterprise 5.5+ only
        CallToolResult vectorOnCe53 = call(specs, "vector_get", Map.of("cluster", "ce53", "collectionName", "v", "key", "k"));
        assertTrue(vectorOnCe53.isError());
        assertTrue(text(vectorOnCe53).contains("Hazelcast 5.3.8, community edition"), text(vectorOnCe53));
        assertTrue(text(vectorOnCe53).contains("requires Hazelcast Enterprise 5.5 or newer"), text(vectorOnCe53));

        // core tools are unaffected
        assertFalse(call(specs, "map_size", Map.of("cluster", "ce57", "mapName", "m")).isError());
    }

    @Test
    void noToolRunsWhileTheMemberVersionIsUnknown() {
        // connected, but the member list (and with it the version) has not arrived
        fake.memberVersions = new String[0];
        registry = new ClusterRegistry(List.of(cluster("only")), ClusterConnectionTest.COMMUNITY, config -> {
            HazelcastInstance client = fake.create(config);
            clientsByClusterName.put(config.getClusterName(), client);
            return client;
        }, java.time.Duration.ofMillis(50));
        List<SyncToolSpecification> specs = new ClusterToolRouter(registry).getToolSpecifications();

        CallToolResult result = call(specs, "map_size", Map.of("mapName", "m"));

        assertTrue(result.isError());
        assertTrue(text(result).contains("version of its members is not known yet"), text(result));
        verify(clientsByClusterName.get("only-name"), never()).getMap(anyString());
    }

    @Test
    void capabilityOfAnUnreachableClusterIsDecidedOnFirstSuccessfulConnect() {
        // "late" is an Enterprise-configured cluster that is down at startup: its version is unknown,
        // so vector tools are published. Once it connects as 5.3.8, the call is rejected with the facts.
        ClusterSettings late = new ClusterSettings("late", "late-name", List.of("a:5701"), Edition.ENTERPRISE,
                "", Secret.none(), Secret.none(), TlsSettings.disabled(), new McpServerConfig.AccessConfig(),
                Duration.ofSeconds(4), Duration.ofSeconds(20));
        fake.memberVersions = new String[]{"5.3.8"};
        registry = new ClusterRegistry(List.of(late), ClusterConnectionTest.ENTERPRISE, fake);
        List<SyncToolSpecification> specs = new ClusterToolRouter(registry).getToolSpecifications();

        assertTrue(specs.stream().anyMatch(s -> s.tool().name().equals("vector_get")),
                "published while the version is unknown");
        CallToolResult result = call(specs, "vector_get", Map.of("collectionName", "v", "key", "k"));
        assertTrue(result.isError());
        assertTrue(text(result).contains("Hazelcast 5.3.8, enterprise edition"), text(result));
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
