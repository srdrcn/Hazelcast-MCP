package io.github.srdrcn.hazelcast.mcp.resources;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Edition;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFactory;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnectionTest;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.modelcontextprotocol.server.McpServerFeatures.SyncResourceSpecification;
import io.modelcontextprotocol.server.McpServerFeatures.SyncResourceTemplateSpecification;
import io.modelcontextprotocol.spec.McpSchema.ReadResourceRequest;
import io.modelcontextprotocol.spec.McpSchema.TextResourceContents;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ClusterResourcesTest {

    private ClusterRegistry registry;
    private ClusterResources resources;

    private static ClusterSettings cluster(String id, McpServerConfig.AccessConfig access) {
        return new ClusterSettings(id, id + "-name", List.of(id + ":5701"), Edition.COMMUNITY,
                "", Secret.none(), Secret.none(), TlsSettings.disabled(), access,
                Duration.ofSeconds(4), Duration.ofSeconds(20));
    }

    @BeforeEach
    void setUp() {
        McpServerConfig.AccessConfig restricted = new McpServerConfig.AccessConfig();
        restricted.setMode("denylist");
        restricted.getDenylist().setMaps(List.of("secrets"));

        ClusterConnectionTest.FakeFactory fake = new ClusterConnectionTest.FakeFactory();
        ClientFactory factory = config -> {
            if (config.getClusterName().startsWith("down")) {
                throw new IllegalStateException("Unable to connect to any cluster.");
            }
            HazelcastInstance client = fake.create(config);
            IMap<Object, Object> map = mock(IMap.class);
            when(map.size()).thenReturn(42);
            when(client.getMap(anyString())).thenReturn(map);
            when(client.getDistributedObjects()).thenReturn(List.of());
            return client;
        };
        registry = new ClusterRegistry(List.of(
                cluster("core", restricted), cluster("down", new McpServerConfig.AccessConfig())),
                ClusterConnectionTest.COMMUNITY, factory);
        registry.connectAll(Duration.ofSeconds(5));
        resources = new ClusterResources(registry);
    }

    @AfterEach
    void tearDown() {
        registry.close();
    }

    private JsonNode read(String uri) throws Exception {
        SyncResourceSpecification spec = resources.getResourceSpecifications().stream()
                .filter(s -> s.resource().uri().equals(uri)).findFirst()
                .orElseThrow(() -> new AssertionError("No resource " + uri));
        TextResourceContents contents = (TextResourceContents)
                spec.readHandler().apply(null, new ReadResourceRequest(uri)).contents().get(0);
        assertEquals(uri, contents.uri());
        return new ObjectMapper().readTree(contents.text());
    }

    private JsonNode readTemplate(String templatePrefix, String uri) throws Exception {
        SyncResourceTemplateSpecification spec = resources.getResourceTemplateSpecifications().stream()
                .filter(s -> s.resourceTemplate().uriTemplate().contains(templatePrefix)).findFirst().orElseThrow();
        TextResourceContents contents = (TextResourceContents)
                spec.readHandler().apply(null, new ReadResourceRequest(uri)).contents().get(0);
        return new ObjectMapper().readTree(contents.text());
    }

    @Test
    void everyResourceUriCarriesAClusterId() {
        List<String> uris = resources.getResourceSpecifications().stream().map(s -> s.resource().uri()).toList();

        assertEquals(List.of(
                "hazelcast://clusters",
                "hazelcast://core/cluster/info", "hazelcast://core/cluster/health", "hazelcast://core/structures/list",
                "hazelcast://down/cluster/info", "hazelcast://down/cluster/health", "hazelcast://down/structures/list"),
                uris);
        assertEquals(List.of("hazelcast://{cluster}/map/{name}/info", "hazelcast://{cluster}/vector/{name}/info"),
                resources.getResourceTemplateSpecifications().stream().map(s -> s.resourceTemplate().uriTemplate()).toList());
    }

    @Test
    void clustersIndexListsAllClusters() throws Exception {
        JsonNode root = read("hazelcast://clusters");

        assertEquals(2, root.get("clusterCount").asInt());
        assertEquals("core", root.get("clusters").get(0).get("id").asText());
        assertEquals("UNREACHABLE", root.get("clusters").get(1).get("status").asText());
    }

    @Test
    void clusterInfoComesFromConfigurationAndMembers() throws Exception {
        JsonNode info = read("hazelcast://core/cluster/info");

        assertEquals("core", info.get("id").asText());
        assertEquals("core-name", info.get("clusterName").asText());
        assertTrue(info.get("connected").asBoolean());
        assertEquals("5.3.8", info.get("version").asText());
        assertEquals("community", info.get("edition").asText());
        assertEquals(1, info.get("memberCount").asInt());
    }

    @Test
    void anUnreachableClusterIsReportedInsideTheDocument() throws Exception {
        JsonNode health = read("hazelcast://down/cluster/health");
        assertEquals("down", health.get("cluster").asText());
        assertFalse(health.get("connected").asBoolean());
        assertEquals("UNREACHABLE", health.get("status").asText());
        assertEquals(-1, health.get("latencyMs").asInt());
        assertTrue(health.has("error"));

        JsonNode structures = read("hazelcast://down/structures/list");
        assertTrue(structures.get("error").asText().contains("Cluster 'down' is not available"));

        JsonNode healthy = read("hazelcast://core/cluster/health");
        assertTrue(healthy.get("connected").asBoolean());
        assertEquals(0, read("hazelcast://core/structures/list").get("totalStructures").asInt());
    }

    @Test
    void mapInfoIsResolvedPerClusterAndHonoursAccessRules() throws Exception {
        JsonNode allowed = readTemplate("/map/", "hazelcast://core/map/orders/info");
        assertEquals("core", allowed.get("cluster").asText());
        assertEquals("orders", allowed.get("name").asText());
        assertEquals(42, allowed.get("entryCount").asInt());

        JsonNode denied = readTemplate("/map/", "hazelcast://core/map/secrets/info");
        assertTrue(denied.get("error").asText().contains("Access denied"), denied.toString());
        assertFalse(denied.has("entryCount"));

        JsonNode unknownCluster = readTemplate("/map/", "hazelcast://nope/map/orders/info");
        assertTrue(unknownCluster.get("error").asText().contains("Available cluster ids: core, down"));

        JsonNode encoded = readTemplate("/map/", "hazelcast://core/map/my%20map+1/info");
        assertEquals("my map+1", encoded.get("name").asText());
    }

    @Test
    void vectorInfoReportsWhyItIsUnavailable() throws Exception {
        JsonNode info = readTemplate("/vector/", "hazelcast://core/vector/embeddings/info");

        assertEquals("core", info.get("cluster").asText());
        assertFalse(info.get("available").asBoolean());
        assertTrue(info.get("message").asText().contains("Enterprise"), info.toString());
    }
}
