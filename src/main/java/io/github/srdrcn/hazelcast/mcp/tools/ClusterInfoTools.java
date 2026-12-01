package io.github.srdrcn.hazelcast.mcp.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.srdrcn.hazelcast.mcp.audit.AuditLogger;
import io.github.srdrcn.hazelcast.mcp.capability.ClusterDescriber;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.serialization.JsonSerializer;
import io.modelcontextprotocol.json.jackson2.JacksonMcpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.modelcontextprotocol.spec.McpSchema.Tool;

import java.util.List;

/**
 * The {@code list_clusters} tool: which clusters this server can reach and what each one supports.
 * It is the entry point for choosing a value for the {@code cluster} argument of every other tool.
 */
public class ClusterInfoTools {

    public static final String LIST_CLUSTERS = "list_clusters";

    private static final JacksonMcpJsonMapper JSON_MAPPER = new JacksonMcpJsonMapper(new ObjectMapper());

    private final ClusterRegistry registry;

    public ClusterInfoTools(ClusterRegistry registry) {
        this.registry = registry;
    }

    public List<McpServerFeatures.SyncToolSpecification> getToolSpecifications() {
        return List.of(listClusters());
    }

    private McpServerFeatures.SyncToolSpecification listClusters() {
        String schema = """
                {
                  "type": "object",
                  "properties": {},
                  "required": []
                }
                """;
        return new McpServerFeatures.SyncToolSpecification(
                Tool.builder().name(LIST_CLUSTERS)
                        .description("List the configured Hazelcast clusters with id, cluster name, connection "
                                + "status, version, edition, member count and supported capabilities. Use an id "
                                + "from this list as the 'cluster' argument of the other tools.")
                        .inputSchema(JSON_MAPPER, schema).build(),
                (exchange, request) -> {
                    long start = System.nanoTime();
                    try {
                        String json = JsonSerializer.toJsonString(ClusterDescriber.describeAll(registry));
                        AuditLogger.toolCall(LIST_CLUSTERS, "-", "-", AuditLogger.OUTCOME_OK, null,
                                (System.nanoTime() - start) / 1_000_000, exchange);
                        return new CallToolResult(List.of(new TextContent(json)), false, null, null);
                    } catch (Exception e) {
                        AuditLogger.toolCall(LIST_CLUSTERS, "-", "-", AuditLogger.OUTCOME_ERROR, null,
                                (System.nanoTime() - start) / 1_000_000, exchange);
                        return new CallToolResult(List.of(new TextContent(
                                "list_clusters failed: " + e.getClass().getSimpleName())), true, null, null);
                    }
                }
        );
    }
}
