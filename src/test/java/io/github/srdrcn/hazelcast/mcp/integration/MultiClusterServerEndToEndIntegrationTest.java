package io.github.srdrcn.hazelcast.mcp.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.srdrcn.hazelcast.mcp.audit.AuditLogger;
import io.github.srdrcn.hazelcast.mcp.audit.LogCapture;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.server.HazelcastMcpServer;
import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.ReadResourceRequest;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.modelcontextprotocol.spec.McpSchema.TextResourceContents;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.freePort;
import static org.junit.jupiter.api.Assertions.*;

/**
 * End to end: the real server, started from a YAML file, serving Streamable HTTP to a real MCP
 * client, in front of a 5.3 cluster (read-only by default), a current cluster (writes enabled)
 * and a third cluster that is down.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MultiClusterServerEndToEndIntegrationTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private HazelcastMcpServer server;
    private McpSyncClient client;

    @BeforeAll
    void startServerAndClient(@TempDir Path tempDir) throws Exception {
        Path yaml = tempDir.resolve("hazelcast-mcp.yaml");
        Files.writeString(yaml, """
                hazelcast:
                  connection:
                    connectTimeoutSeconds: 3
                    retryIntervalSeconds: 60
                  clusters:
                    - id: legacy
                      name: %s
                      members: ["%s"]
                    - id: current
                      name: %s
                      members: ["%s"]
                      access:
                        operations:
                          write: true
                    - id: down
                      name: nobody-home
                      members: ["127.0.0.1:%d"]
                mcp:
                  server:
                    transport: http
                    http:
                      host: 127.0.0.1
                      port: 0
                """.formatted(
                TestClusters.LEGACY_CLUSTER_NAME, TestClusters.LEGACY.getMemberAddress(),
                TestClusters.CURRENT_CLUSTER_NAME, TestClusters.CURRENT.getMemberAddress(),
                freePort()));

        server = new HazelcastMcpServer();
        server.start(McpServerConfig.load(yaml.toString(), name -> null)); // one cluster is down: must still start

        client = McpClient.sync(HttpClientStreamableHttpTransport
                        .builder("http://127.0.0.1:" + server.httpPort())
                        .endpoint("/mcp")
                        .build())
                .requestTimeout(Duration.ofSeconds(30))
                .build();
        client.initialize();
    }

    @AfterAll
    void stop() {
        if (client != null) {
            client.closeGracefully();
        }
        if (server != null) {
            server.stop();
        }
    }

    private CallToolResult call(String tool, Map<String, Object> args) {
        return client.callTool(new CallToolRequest(tool, args));
    }

    private static String text(CallToolResult result) {
        return ((TextContent) result.content().get(0)).text();
    }

    private String ok(String tool, Map<String, Object> args) {
        CallToolResult result = call(tool, args);
        assertFalse(Boolean.TRUE.equals(result.isError()), tool + " failed: " + text(result));
        return text(result);
    }

    private String error(String tool, Map<String, Object> args) {
        CallToolResult result = call(tool, args);
        assertTrue(Boolean.TRUE.equals(result.isError()), tool + " should have failed: " + text(result));
        return text(result);
    }

    private JsonNode readResource(String uri) throws Exception {
        TextResourceContents contents = (TextResourceContents)
                client.readResource(new ReadResourceRequest(uri)).contents().get(0);
        return JSON.readTree(contents.text());
    }

    @Test
    void publishedToolsCarryTheClusterArgumentAndOmitUnsupportedOnes() {
        List<Tool> tools = client.listTools().tools();
        List<String> names = tools.stream().map(Tool::name).toList();

        assertEquals(49, names.size(), "list_clusters + 48 routed tools: " + names);
        assertTrue(names.contains("list_clusters"));
        assertTrue(names.stream().noneMatch(n -> n.startsWith("atomic_") || n.startsWith("vector_")),
                "no configured cluster can serve AtomicLong or VectorCollection with the Community client");

        for (Tool tool : tools) {
            if (tool.name().equals("list_clusters")) {
                assertFalse(tool.inputSchema().properties().containsKey("cluster"));
                continue;
            }
            assertTrue(tool.inputSchema().required().contains("cluster"), tool.name() + " must require 'cluster'");
            @SuppressWarnings("unchecked")
            Map<String, Object> property = (Map<String, Object>) tool.inputSchema().properties().get("cluster");
            assertEquals(List.of("legacy", "current", "down"), property.get("enum"), tool.name());
        }
    }

    @Test
    void listClustersShowsBothVersionsAndTheClusterThatIsDown() throws Exception {
        JsonNode root = JSON.readTree(ok("list_clusters", Map.of()));

        assertEquals(3, root.get("clusterCount").asInt());
        JsonNode legacy = root.get("clusters").get(0);
        JsonNode current = root.get("clusters").get(1);
        JsonNode down = root.get("clusters").get(2);

        assertEquals("legacy", legacy.get("id").asText());
        assertEquals("CONNECTED", legacy.get("status").asText());
        assertTrue(legacy.get("version").asText().startsWith("5.3."), legacy.toString());
        assertEquals(1, legacy.get("memberCount").asInt());
        assertEquals("community", legacy.get("edition").asText());
        assertEquals(8, legacy.get("capabilities").size());

        assertEquals("current", current.get("id").asText());
        assertEquals("CONNECTED", current.get("status").asText());
        assertTrue(current.get("version").asText().startsWith("5.7."), current.toString());

        assertEquals("down", down.get("id").asText());
        assertEquals("UNREACHABLE", down.get("status").asText());
        assertFalse(down.get("connected").asBoolean());
        assertTrue(down.get("version").isNull());
        assertTrue(down.has("error"));
    }

    @Test
    void callsAreRoutedAndAccessRulesApplyPerCluster() {
        // 'current' has writes enabled
        ok("map_put", Map.of("cluster", "current", "mapName", "e2e", "key", "k", "value", Map.of("from", "current")));
        assertTrue(ok("map_get", Map.of("cluster", "current", "mapName", "e2e", "key", "k")).contains("current"));

        // the same key does not exist on the other cluster
        assertTrue(ok("map_get", Map.of("cluster", "legacy", "mapName", "e2e", "key", "k")).contains("not found"));

        // 'legacy' runs with the defaults: read-only
        String denied = error("map_put", Map.of("cluster", "legacy", "mapName", "e2e", "key", "k", "value", 1));
        assertTrue(denied.contains("Write operations are disabled for cluster 'legacy'"), denied);
        String sqlDenied = error("sql_execute", Map.of("cluster", "legacy", "query", "DELETE FROM e2e"));
        assertTrue(sqlDenied.contains("Only SELECT statements are allowed"), sqlDenied);
        assertTrue(ok("map_size", Map.of("cluster", "legacy", "mapName", "e2e")).contains("0 entries"));
    }

    @Test
    void aClusterThatIsDownOnlyAffectsItsOwnCalls() {
        String unavailable = error("map_size", Map.of("cluster", "down", "mapName", "e2e"));
        assertTrue(unavailable.contains("Cluster 'down' is not available"), unavailable);

        ok("map_size", Map.of("cluster", "legacy", "mapName", "e2e"));
        ok("map_size", Map.of("cluster", "current", "mapName", "e2e"));
    }

    @Test
    void missingAndUnknownClusterAreExplained() {
        String missing = error("map_size", Map.of("mapName", "e2e"));
        assertTrue(missing.contains("'cluster' is required"), missing);
        assertTrue(missing.contains("legacy, current, down"), missing);

        String unknown = error("map_size", Map.of("cluster", "staging", "mapName", "e2e"));
        assertTrue(unknown.contains("Unknown cluster 'staging'"), unknown);
        assertTrue(unknown.contains("Available cluster ids: legacy, current, down"), unknown);
    }

    @Test
    void resourcesAreAddressedByClusterId() throws Exception {
        List<String> uris = client.listResources().resources().stream().map(r -> r.uri()).toList();
        assertTrue(uris.containsAll(List.of("hazelcast://clusters",
                "hazelcast://legacy/cluster/info", "hazelcast://legacy/cluster/health", "hazelcast://legacy/structures/list",
                "hazelcast://current/cluster/info", "hazelcast://down/cluster/health")), uris.toString());
        List<String> templates = client.listResourceTemplates().resourceTemplates().stream()
                .map(t -> t.uriTemplate()).toList();
        assertEquals(Set.of("hazelcast://{cluster}/map/{name}/info", "hazelcast://{cluster}/vector/{name}/info"),
                Set.copyOf(templates));

        assertEquals(3, readResource("hazelcast://clusters").get("clusterCount").asInt());

        JsonNode info = readResource("hazelcast://legacy/cluster/info");
        assertEquals(TestClusters.LEGACY_CLUSTER_NAME, info.get("clusterName").asText());
        assertTrue(info.get("version").asText().startsWith("5.3."));
        assertEquals(1, info.get("members").size());

        assertFalse(readResource("hazelcast://down/cluster/health").get("connected").asBoolean());

        // template resource, resolved per cluster
        ok("map_put", Map.of("cluster", "current", "mapName", "e2e-resource", "key", "a", "value", 1));
        JsonNode onCurrent = readResource("hazelcast://current/map/e2e-resource/info");
        assertEquals("current", onCurrent.get("cluster").asText());
        assertEquals(1, onCurrent.get("entryCount").asInt());
        assertEquals(0, readResource("hazelcast://legacy/map/e2e-resource/info").get("entryCount").asInt());
    }

    @Test
    void callsOverHttpAreAudited() {
        try (LogCapture audit = LogCapture.of(AuditLogger.LOGGER_NAME)) {
            ok("map_size", Map.of("cluster", "legacy", "mapName", "e2e-audit"));
            error("map_delete", Map.of("cluster", "legacy", "mapName", "e2e-audit", "key", "private-key"));
            error("queue_size", Map.of("cluster", "down", "queueName", "jobs"));

            List<String> lines = audit.messages();
            assertEquals(3, lines.size(), lines.toString());
            assertTrue(lines.get(0).startsWith("AUDIT tool=map_size cluster=legacy target=map:e2e-audit outcome=ok"), lines.get(0));
            assertTrue(lines.get(1).startsWith("AUDIT tool=map_delete cluster=legacy target=map:e2e-audit outcome=error"), lines.get(1));
            assertTrue(lines.get(2).startsWith("AUDIT tool=queue_size cluster=down target=queue:jobs outcome=rejected reason=cluster_unavailable"), lines.get(2));
            for (String line : lines) {
                assertTrue(line.contains(" session=") && !line.contains("session=- "), "session id recorded: " + line);
                assertFalse(line.contains("private-key"), line);
            }
        }
    }
}
