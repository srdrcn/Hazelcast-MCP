package io.github.srdrcn.hazelcast.mcp.tools;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Edition;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFactory;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnectionTest;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ClusterInfoToolsTest {

    private static ClusterSettings cluster(String id, Edition edition, Secret password) {
        return new ClusterSettings(id, id + "-name", List.of(id + ":5701"), edition,
                password.isPresent() ? "reader" : "", password, Secret.none(), TlsSettings.disabled(),
                new McpServerConfig.AccessConfig(), Duration.ofSeconds(4), Duration.ofSeconds(20));
    }

    private static JsonNode listClusters(ClusterRegistry registry) throws Exception {
        SyncToolSpecification spec = new ClusterInfoTools(registry).getToolSpecifications().get(0);
        assertEquals("list_clusters", spec.tool().name());
        assertTrue(spec.tool().inputSchema().properties().isEmpty(), "list_clusters takes no arguments");
        CallToolResult result = spec.callHandler().apply(null, new CallToolRequest("list_clusters", Map.of()));
        assertFalse(result.isError());
        return new ObjectMapper().readTree(((TextContent) result.content().get(0)).text());
    }

    private static List<String> strings(JsonNode array) {
        List<String> values = new ArrayList<>();
        array.forEach(node -> values.add(node.asText()));
        return values;
    }

    @Test
    void reportsEveryClusterWithStatusVersionEditionMembersAndCapabilities() throws Exception {
        ClusterConnectionTest.FakeFactory fake = new ClusterConnectionTest.FakeFactory();
        ClientFactory factory = config -> {
            if (config.getClusterName().startsWith("down")) {
                throw new IllegalStateException("Unable to connect to any cluster.");
            }
            synchronized (fake) { // connectAll() connects in parallel; the fake's version field is shared
                fake.memberVersions = config.getClusterName().startsWith("old")
                        ? new String[]{"5.3.8", "5.3.8", "5.3.8"} : new String[]{"5.7.0"};
                return fake.create(config);
            }
        };
        try (ClusterRegistry registry = new ClusterRegistry(List.of(
                cluster("old", Edition.COMMUNITY, Secret.none()),
                cluster("new", Edition.ENTERPRISE, Secret.of("hunter2")),
                cluster("down", Edition.COMMUNITY, Secret.none())),
                ClusterConnectionTest.ENTERPRISE, factory)) {
            registry.connectAll(Duration.ofSeconds(5));

            JsonNode root = listClusters(registry);
            assertEquals(3, root.get("clusterCount").asInt());
            assertEquals("5.7.0", root.get("client").get("version").asText());
            assertEquals("enterprise", root.get("client").get("edition").asText());

            JsonNode old = root.get("clusters").get(0);
            assertEquals("old", old.get("id").asText());
            assertEquals("old-name", old.get("clusterName").asText());
            assertEquals("CONNECTED", old.get("status").asText());
            assertTrue(old.get("connected").asBoolean());
            assertEquals("5.3.8", old.get("version").asText());
            assertEquals("community", old.get("edition").asText());
            assertEquals(3, old.get("memberCount").asInt());
            List<String> oldCapabilities = strings(old.get("capabilities"));
            assertTrue(oldCapabilities.containsAll(List.of("map", "sql", "queue", "list", "set", "multimap",
                    "topic", "ringbuffer", "atomic_long")), oldCapabilities.toString());
            assertFalse(oldCapabilities.contains("vector_collection"));
            assertTrue(old.get("unsupportedCapabilities").has("vector_collection"));

            JsonNode recent = root.get("clusters").get(1);
            assertEquals("5.7.0", recent.get("version").asText());
            assertEquals("enterprise", recent.get("edition").asText());
            assertEquals(1, recent.get("memberCount").asInt());
            assertEquals(10, recent.get("capabilities").size(), "Enterprise 5.7 with the Enterprise client: everything");
            assertFalse(recent.has("unsupportedCapabilities"));

            JsonNode down = root.get("clusters").get(2);
            assertEquals("UNREACHABLE", down.get("status").asText());
            assertFalse(down.get("connected").asBoolean());
            assertTrue(down.get("version").isNull());
            assertEquals(0, down.get("memberCount").asInt());
            assertEquals(0, down.get("capabilities").size());
            assertTrue(strings(down.get("undeterminedCapabilities")).contains("map"));
            assertTrue(down.get("error").asText().contains("down:5701"), down.get("error").asText());

            assertFalse(root.toString().contains("hunter2"), "credentials must never be listed");
            assertFalse(root.toString().contains("reader"), "usernames are not listed either");
        }
    }

    @Test
    void withTheCommunityClientAtomicLongAndVectorAreReportedAsUnsupportedEverywhere() throws Exception {
        try (ClusterRegistry registry = new ClusterRegistry(
                List.of(cluster("old", Edition.COMMUNITY, Secret.none())),
                ClusterConnectionTest.COMMUNITY, new ClusterConnectionTest.FakeFactory())) {
            registry.connectAll(Duration.ofSeconds(5));

            JsonNode cluster = listClusters(registry).get("clusters").get(0);

            assertEquals(8, cluster.get("capabilities").size());
            assertTrue(cluster.get("unsupportedCapabilities").get("atomic_long").asText().contains("Enterprise client"));
            assertTrue(cluster.get("unsupportedCapabilities").has("vector_collection"));
        }
    }
}
