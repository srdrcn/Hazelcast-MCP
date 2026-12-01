package io.github.srdrcn.hazelcast.mcp.tools;

import com.hazelcast.core.HazelcastInstance;
import io.github.srdrcn.hazelcast.mcp.access.AccessController;
import io.github.srdrcn.hazelcast.mcp.audit.AuditLogger;
import io.github.srdrcn.hazelcast.mcp.capability.Capability;
import io.github.srdrcn.hazelcast.mcp.capability.CapabilityRules;
import io.github.srdrcn.hazelcast.mcp.capability.Support;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFeatures;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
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
 *
 * <p>Capabilities: a tool is published only if at least one configured cluster might support it
 * (see {@link CapabilityRules}), and each call is checked again against the cluster it addresses,
 * because clusters of different versions and editions sit behind the same tool.
 */
public class ClusterToolRouter {

    public static final String CLUSTER_PARAM = "cluster";

    private static final Logger logger = LoggerFactory.getLogger(ClusterToolRouter.class);

    private final ClusterRegistry registry;
    private final ClientFeatures clientFeatures;
    /** cluster id -> tool name -> the tool bound to that cluster. */
    private final Map<String, Map<String, SyncToolSpecification>> toolsByCluster = new LinkedHashMap<>();

    public ClusterToolRouter(ClusterRegistry registry) {
        this.registry = registry;
        this.clientFeatures = registry.clientFeatures();
        for (ClusterConnection connection : registry.all()) {
            Map<String, SyncToolSpecification> tools = new LinkedHashMap<>();
            for (SyncToolSpecification spec : createTools(connection)) {
                tools.put(spec.tool().name(), spec);
            }
            toolsByCluster.put(connection.id(), tools);
        }
    }

    /**
     * The routed tools, one specification per tool name. Tools that no configured cluster can
     * support are left out, so clients are not offered something that can never work.
     */
    public List<SyncToolSpecification> getToolSpecifications() {
        Map<String, SyncToolSpecification> template = toolsByCluster.values().iterator().next();
        List<SyncToolSpecification> routed = new ArrayList<>();
        Map<Capability, Integer> omitted = new TreeMap<>();
        for (SyncToolSpecification spec : template.values()) {
            String toolName = spec.tool().name();
            Capability capability = Capability.forTool(toolName);
            if (!anyClusterMaySupport(capability)) {
                omitted.merge(capability, 1, Integer::sum);
                continue;
            }
            routed.add(new SyncToolSpecification(withClusterParameter(spec.tool()),
                    (exchange, request) -> route(toolName, exchange, request)));
        }
        omitted.forEach((capability, count) -> logger.info(
                "Not registering the {} {} tool(s): no configured cluster supports them. {}",
                count, capability.label(), firstReason(capability)));
        return routed;
    }

    /** A cluster whose version is still unknown counts as "might support". */
    private boolean anyClusterMaySupport(Capability capability) {
        for (ClusterConnection connection : registry.all()) {
            if (!CapabilityRules.evaluate(capability, connection, clientFeatures).isUnsupported()) {
                return true;
            }
        }
        return false;
    }

    private String firstReason(Capability capability) {
        ClusterConnection first = registry.all().iterator().next();
        return "Cluster '" + first.id() + "': " + CapabilityRules.evaluate(capability, first, clientFeatures).reason();
    }

    private CallToolResult route(String toolName, McpSyncServerExchange exchange, CallToolRequest request) {
        long start = System.nanoTime();
        Map<String, Object> arguments = request.arguments() != null ? request.arguments() : Map.of();
        CallToolRequest call = request.arguments() != null ? request
                : new CallToolRequest(request.name(), arguments, request.meta());
        String target = AuditLogger.target(toolName, arguments);

        Object requested = arguments.get(CLUSTER_PARAM);
        if (requested != null && !(requested instanceof String)) {
            return rejected(toolName, "?", target, "invalid_cluster_argument", start, exchange,
                    "Parameter 'cluster' must be a string. Available cluster ids: "
                            + String.join(", ", registry.ids()));
        }

        ClusterConnection connection;
        try {
            connection = registry.resolve((String) requested);
        } catch (UnknownClusterException e) {
            return rejected(toolName, requested != null ? (String) requested : "-", target,
                    "unknown_cluster", start, exchange, e.getMessage());
        }
        String cluster = connection.id();

        // What can be ruled out without the member version (client jar, edition) is ruled out first,
        // so the answer does not depend on whether the cluster happens to be reachable.
        Capability capability = Capability.forTool(toolName);
        Support support = CapabilityRules.evaluate(capability, connection, clientFeatures);
        if (support.isUnsupported()) {
            return rejected(toolName, cluster, target, "unsupported", start, exchange,
                    unsupported(toolName, connection, support));
        }

        try {
            connection.getClient(); // connects on first use; fails fast while the cluster is down
        } catch (ClusterUnavailableException e) {
            return rejected(toolName, cluster, target, "cluster_unavailable", start, exchange, e.getMessage());
        }

        // Now the member version is known, and it decides. A tool never runs on a cluster whose
        // version could not be read: without it the capability check would be a guess.
        support = CapabilityRules.evaluate(capability, connection, clientFeatures);
        if (support.isUnsupported()) {
            return rejected(toolName, cluster, target, "unsupported", start, exchange,
                    unsupported(toolName, connection, support));
        }
        if (!support.isSupported()) {
            return rejected(toolName, cluster, target, "version_unknown", start, exchange,
                    "Cluster '" + cluster + "' is connected, but the version of its members is not known yet, "
                            + "so it cannot be decided whether '" + toolName + "' is supported there. "
                            + "Try again in a moment.");
        }

        CallToolResult result;
        try {
            result = toolsByCluster.get(cluster).get(toolName).callHandler().apply(exchange, call);
        } catch (ClusterUnavailableException e) {
            // the connection dropped between the check and the call
            return rejected(toolName, cluster, target, "cluster_unavailable", start, exchange, e.getMessage());
        } catch (RuntimeException e) {
            result = error(toolName + " failed on cluster '" + cluster + "': "
                    + (e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName()));
        }
        AuditLogger.toolCall(toolName, cluster, target,
                Boolean.TRUE.equals(result.isError()) ? AuditLogger.OUTCOME_ERROR : AuditLogger.OUTCOME_OK,
                null, elapsedMs(start), exchange);
        return result;
    }

    /** Turn a call down before the tool runs, and say so in the audit log. */
    private static CallToolResult rejected(String toolName, String cluster, String target, String reason,
                                           long start, McpSyncServerExchange exchange, String message) {
        AuditLogger.toolCall(toolName, cluster, target, AuditLogger.OUTCOME_REJECTED, reason,
                elapsedMs(start), exchange);
        return error(message);
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    private static String unsupported(String toolName, ClusterConnection connection, Support support) {
        String version = connection.memberVersion().map(v -> "Hazelcast " + v).orElse("version not yet known");
        return "Tool '" + toolName + "' is not supported on cluster '" + connection.id() + "' (" + version
                + ", " + connection.settings().edition().label() + " edition): " + support.reason();
    }

    /** Copy of the tool definition whose input schema also declares the {@code cluster} argument. */
    private Tool withClusterParameter(Tool tool) {
        List<String> ids = registry.ids();
        boolean required = ids.size() > 1;

        Map<String, Object> clusterProperty = new LinkedHashMap<>();
        clusterProperty.put("type", "string");
        clusterProperty.put("enum", ids);
        clusterProperty.put("description", required
                ? "Id of the Hazelcast cluster to run this on (required). One of: " + String.join(", ", ids)
                        + ". Call list_clusters for status, version and capabilities."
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
