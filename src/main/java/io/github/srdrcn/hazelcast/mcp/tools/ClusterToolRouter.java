package io.github.srdrcn.hazelcast.mcp.tools;

import com.hazelcast.core.HazelcastInstance;
import io.github.srdrcn.hazelcast.mcp.access.AccessController;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnection;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterUnavailableException;
import io.github.srdrcn.hazelcast.mcp.connection.UnknownClusterException;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.JsonSchema;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.modelcontextprotocol.spec.McpSchema.Tool;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Exposes every data-structure tool once and routes each call to the cluster named by the
 * {@value #CLUSTER_PARAM} argument.
 *
 * <p>The tool classes themselves stay single-cluster: one set of tool instances exists per
 * cluster, each bound to that cluster's connection and access rules. The router adds the
 * {@code cluster} argument to the published schemas and picks the right instance per call, so the
 * behaviour of an individual tool is exactly what it was for a single cluster.
 *
 * <p>{@code cluster} is required when more than one cluster is configured and optional otherwise.
 */
public class ClusterToolRouter {

    public static final String CLUSTER_PARAM = "cluster";

    private final ClusterRegistry registry;
    /** cluster id -> tool name -> the tool bound to that cluster. */
    private final Map<String, Map<String, SyncToolSpecification>> toolsByCluster = new LinkedHashMap<>();

    public ClusterToolRouter(ClusterRegistry registry) {
        this.registry = registry;
        for (ClusterConnection connection : registry.all()) {
            Map<String, SyncToolSpecification> tools = new LinkedHashMap<>();
            for (SyncToolSpecification spec : createTools(connection)) {
                tools.put(spec.tool().name(), spec);
            }
            toolsByCluster.put(connection.id(), tools);
        }
    }

    /** The routed tools, one specification per tool name. */
    public List<SyncToolSpecification> getToolSpecifications() {
        Map<String, SyncToolSpecification> template = toolsByCluster.values().iterator().next();
        List<SyncToolSpecification> routed = new ArrayList<>();
        for (SyncToolSpecification spec : template.values()) {
            String toolName = spec.tool().name();
            routed.add(new SyncToolSpecification(withClusterParameter(spec.tool()),
                    (exchange, request) -> route(toolName, exchange, request)));
        }
        return routed;
    }

    private CallToolResult route(String toolName, McpSyncServerExchange exchange, CallToolRequest request) {
        Map<String, Object> arguments = request.arguments() != null ? request.arguments() : Map.of();
        CallToolRequest call = request.arguments() != null ? request
                : new CallToolRequest(request.name(), arguments, request.meta());

        Object requested = arguments.get(CLUSTER_PARAM);
        if (requested != null && !(requested instanceof String)) {
            return error("Parameter 'cluster' must be a string. Available cluster ids: "
                    + String.join(", ", registry.ids()));
        }

        ClusterConnection connection;
        try {
            connection = registry.resolve((String) requested);
        } catch (UnknownClusterException e) {
            return error(e.getMessage());
        }

        try {
            connection.getClient(); // connects on first use; fails fast while the cluster is down
        } catch (ClusterUnavailableException e) {
            return error(e.getMessage());
        }

        try {
            return toolsByCluster.get(connection.id()).get(toolName).callHandler().apply(exchange, call);
        } catch (ClusterUnavailableException e) {
            return error(e.getMessage()); // the connection dropped between the check and the call
        } catch (RuntimeException e) {
            return error(toolName + " failed on cluster '" + connection.id() + "': "
                    + (e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName()));
        }
    }

    /** Copy of the tool definition whose input schema also declares the {@code cluster} argument. */
    private Tool withClusterParameter(Tool tool) {
        List<String> ids = registry.ids();
        boolean required = ids.size() > 1;

        Map<String, Object> clusterProperty = new LinkedHashMap<>();
        clusterProperty.put("type", "string");
        clusterProperty.put("enum", ids);
        clusterProperty.put("description", required
                ? "Id of the Hazelcast cluster to run this on (required). One of: " + String.join(", ", ids) + "."
                : "Id of the Hazelcast cluster to run this on. Optional: '" + ids.get(0)
                        + "' is the only configured cluster.");

        JsonSchema original = tool.inputSchema();
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put(CLUSTER_PARAM, clusterProperty);
        if (original != null && original.properties() != null) {
            properties.putAll(original.properties());
        }
        List<String> requiredFields = new ArrayList<>();
        if (required) {
            requiredFields.add(CLUSTER_PARAM);
        }
        if (original != null && original.required() != null) {
            requiredFields.addAll(original.required());
        }

        JsonSchema schema = new JsonSchema(
                original != null && original.type() != null ? original.type() : "object",
                properties, requiredFields,
                original != null ? original.additionalProperties() : null,
                original != null ? original.defs() : null,
                original != null ? original.definitions() : null);

        return Tool.builder()
                .name(tool.name())
                .title(tool.title())
                .description(tool.description())
                .inputSchema(schema)
                .outputSchema(tool.outputSchema())
                .annotations(tool.annotations())
                .meta(tool.meta())
                .build();
    }

    private static List<SyncToolSpecification> createTools(ClusterConnection connection) {
        Supplier<HazelcastInstance> client = connection::getClient;
        AccessController access = connection.accessController();
        List<SyncToolSpecification> tools = new ArrayList<>();
        tools.addAll(new MapTools(client, access).getToolSpecifications());
        tools.addAll(new SqlTools(client, access).getToolSpecifications());
        tools.addAll(new VectorTools(client, access).getToolSpecifications());
        tools.addAll(new QueueTools(client, access).getToolSpecifications());
        tools.addAll(new CollectionTools(client, access).getToolSpecifications());
        tools.addAll(new MultiMapTools(client, access).getToolSpecifications());
        tools.addAll(new AtomicTools(client, access).getToolSpecifications());
        tools.addAll(new TopicTools(client, access).getToolSpecifications());
        tools.addAll(new RingbufferTools(client, access).getToolSpecifications());
        return tools;
    }

    private static CallToolResult error(String message) {
        return new CallToolResult(List.of(new TextContent(message)), true, null, null);
    }
}
