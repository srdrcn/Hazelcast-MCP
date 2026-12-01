package io.github.srdrcn.hazelcast.mcp.resources;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.DistributedObject;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import io.github.srdrcn.hazelcast.mcp.audit.AuditLogger;
import io.github.srdrcn.hazelcast.mcp.capability.Capability;
import io.github.srdrcn.hazelcast.mcp.capability.CapabilityRules;
import io.github.srdrcn.hazelcast.mcp.capability.ClusterDescriber;
import io.github.srdrcn.hazelcast.mcp.capability.Support;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnection;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.serialization.JsonSerializer;
import io.modelcontextprotocol.server.McpServerFeatures.SyncResourceSpecification;
import io.modelcontextprotocol.server.McpServerFeatures.SyncResourceTemplateSpecification;
import io.modelcontextprotocol.spec.McpSchema.ReadResourceResult;
import io.modelcontextprotocol.spec.McpSchema.Resource;
import io.modelcontextprotocol.spec.McpSchema.ResourceTemplate;
import io.modelcontextprotocol.spec.McpSchema.TextResourceContents;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * MCP resources: read-only context about the configured clusters (P0-4).
 *
 * <p>Every resource names its cluster in the URI:
 * <ul>
 *   <li>{@code hazelcast://clusters} — all clusters with status, version, edition and capabilities</li>
 *   <li>{@code hazelcast://{cluster}/cluster/info} — members and capabilities of one cluster</li>
 *   <li>{@code hazelcast://{cluster}/cluster/health} — connection state and latency</li>
 *   <li>{@code hazelcast://{cluster}/structures/list} — distributed objects of one cluster</li>
 *   <li>{@code hazelcast://{cluster}/map/{name}/info} — one map (template)</li>
 *   <li>{@code hazelcast://{cluster}/vector/{name}/info} — one vector collection (template)</li>
 * </ul>
 * A resource never fails the read: problems are reported inside the JSON document.
 */
public class ClusterResources {

    public static final String SCHEME = "hazelcast://";
    public static final String CLUSTERS_URI = SCHEME + "clusters";
    private static final String JSON = "application/json";

    private final ClusterRegistry registry;

    public ClusterResources(ClusterRegistry registry) {
        this.registry = registry;
    }

    /** The cluster index plus the three fixed resources of each configured cluster. */
    public List<SyncResourceSpecification> getResourceSpecifications() {
        List<SyncResourceSpecification> specs = new ArrayList<>();
        specs.add(audited(clusters(), "-"));
        for (ClusterConnection connection : registry.all()) {
            specs.add(audited(clusterInfo(connection), connection.id()));
            specs.add(audited(clusterHealth(connection), connection.id()));
            specs.add(audited(structuresList(connection), connection.id()));
        }
        return specs;
    }

    /** Resources that take a structure name. */
    public List<SyncResourceTemplateSpecification> getResourceTemplateSpecifications() {
        List<SyncResourceTemplateSpecification> specs = new ArrayList<>();
        for (SyncResourceTemplateSpecification spec : List.of(mapInfo(), vectorInfo())) {
            specs.add(new SyncResourceTemplateSpecification(spec.resourceTemplate(), (exchange, request) -> {
                ReadResourceResult result = spec.readHandler().apply(exchange, request);
                AuditLogger.resourceRead(request.uri(), "-", AuditLogger.OUTCOME_OK, exchange);
                return result;
            }));
        }
        return specs;
    }

    /** Every resource read leaves an audit record, like a tool call. */
    private static SyncResourceSpecification audited(SyncResourceSpecification spec, String clusterId) {
        return new SyncResourceSpecification(spec.resource(), (exchange, request) -> {
            ReadResourceResult result = spec.readHandler().apply(exchange, request);
            AuditLogger.resourceRead(spec.resource().uri(), clusterId, AuditLogger.OUTCOME_OK, exchange);
            return result;
        });
    }

    public static String clusterInfoUri(String clusterId) {
        return SCHEME + clusterId + "/cluster/info";
    }

    public static String clusterHealthUri(String clusterId) {
        return SCHEME + clusterId + "/cluster/health";
    }

    public static String structuresListUri(String clusterId) {
        return SCHEME + clusterId + "/structures/list";
    }

    // --- hazelcast://clusters ---

    private SyncResourceSpecification clusters() {
        return new SyncResourceSpecification(
                new Resource(CLUSTERS_URI, "Clusters",
                        "All configured Hazelcast clusters: id, cluster name, connection status, version, "
                                + "edition, member count and capabilities",
                        JSON, null, null, null, null),
                (exchange, request) -> json(CLUSTERS_URI, ClusterDescriber.describeAll(registry)));
    }

    // --- hazelcast://{cluster}/cluster/info ---

    private SyncResourceSpecification clusterInfo(ClusterConnection connection) {
        String uri = clusterInfoUri(connection.id());
        return new SyncResourceSpecification(
                new Resource(uri, "Cluster Info (" + connection.id() + ")",
                        "Cluster '" + connection.id() + "': cluster name, version, edition, members, "
                                + "connection state and capabilities",
                        JSON, null, null, null, null),
                (exchange, request) -> {
                    Map<String, Object> info = ClusterDescriber.describe(connection, registry.clientFeatures());
                    try {
                        if (connection.isConnected()) {
                            Set<Member> members = connection.getClient().getCluster().getMembers();
                            List<Map<String, Object>> memberList = new ArrayList<>();
                            for (Member m : members) {
                                Map<String, Object> member = new LinkedHashMap<>();
                                member.put("address", m.getAddress().toString());
                                member.put("uuid", m.getUuid().toString());
                                member.put("liteMember", m.isLiteMember());
                                member.put("version", String.valueOf(m.getVersion()));
                                memberList.add(member);
                            }
                            info.put("members", memberList);
                        }
                    } catch (Exception e) {
                        info.put("membersError", message(e));
                    }
                    return json(uri, info);
                });
    }

    // --- hazelcast://{cluster}/cluster/health ---

    private SyncResourceSpecification clusterHealth(ClusterConnection connection) {
        String uri = clusterHealthUri(connection.id());
        return new SyncResourceSpecification(
                new Resource(uri, "Cluster Health (" + connection.id() + ")",
                        "Cluster '" + connection.id() + "': connection status, member count and response latency",
                        JSON, null, null, null, null),
                (exchange, request) -> {
                    long start = System.nanoTime();
                    boolean connected = connection.isConnected();
                    int memberCount = connection.memberCount();
                    long latencyMs = connected ? (System.nanoTime() - start) / 1_000_000 : -1;

                    Map<String, Object> result = new LinkedHashMap<>();
                    result.put("cluster", connection.id());
                    result.put("status", connection.state().name());
                    result.put("connected", connected);
                    result.put("memberCount", memberCount);
                    result.put("latencyMs", latencyMs);
                    if (!connected && connection.lastError() != null) {
                        result.put("error", connection.lastError());
                    }
                    return json(uri, result);
                });
    }

    // --- hazelcast://{cluster}/structures/list ---

    private SyncResourceSpecification structuresList(ClusterConnection connection) {
        String uri = structuresListUri(connection.id());
        return new SyncResourceSpecification(
                new Resource(uri, "Data Structures (" + connection.id() + ")",
                        "Cluster '" + connection.id() + "': all distributed objects (maps, queues, topics, etc.) "
                                + "with type and size",
                        JSON, null, null, null, null),
                (exchange, request) -> {
                    try {
                        HazelcastInstance client = connection.getClient();
                        Collection<DistributedObject> objects = client.getDistributedObjects();

                        List<Map<String, Object>> structures = new ArrayList<>();
                        for (DistributedObject obj : objects) {
                            Map<String, Object> entry = new LinkedHashMap<>();
                            entry.put("name", obj.getName());
                            entry.put("serviceName", obj.getServiceName());
                            entry.put("type", getSimpleType(obj.getServiceName()));
                            if (obj instanceof IMap<?, ?> map) {
                                try {
                                    entry.put("size", map.size());
                                } catch (Exception e) {
                                    entry.put("size", "unknown");
                                }
                            }
                            structures.add(entry);
                        }
                        structures.sort(Comparator.comparing((Map<String, Object> m) -> (String) m.get("type"))
                                .thenComparing(m -> (String) m.get("name")));

                        Map<String, Object> result = new LinkedHashMap<>();
                        result.put("cluster", connection.id());
                        result.put("totalStructures", structures.size());
                        result.put("structures", structures);
                        return json(uri, result);
                    } catch (Exception e) {
                        return json(uri, error(connection.id(), e));
                    }
                });
    }

    // --- hazelcast://{cluster}/map/{name}/info ---

    private SyncResourceTemplateSpecification mapInfo() {
        return new SyncResourceTemplateSpecification(
                new ResourceTemplate(SCHEME + "{cluster}/map/{name}/info", "Map Info", null,
                        "Detailed information about one IMap: entry count and local statistics. {cluster} is a "
                                + "cluster id (" + String.join(", ", registry.ids()) + "), {name} the map name, "
                                + "e.g. " + SCHEME + registry.ids().get(0) + "/map/session-cache/info",
                        JSON, null),
                (exchange, request) -> {
                    String uri = request.uri();
                    try {
                        StructureUri parsed = StructureUri.parse(uri, "map");
                        ClusterConnection connection = registry.resolve(parsed.cluster());
                        if (!connection.accessController().isMapAccessible(parsed.name())) {
                            return json(uri, Map.of("cluster", connection.id(), "name", parsed.name(),
                                    "error", connection.accessController().getDenialMessage("get", parsed.name())));
                        }
                        IMap<Object, Object> map = connection.getClient().getMap(parsed.name());

                        Map<String, Object> info = new LinkedHashMap<>();
                        info.put("cluster", connection.id());
                        info.put("name", parsed.name());
                        info.put("entryCount", map.size());
                        info.put("type", "IMap");

                        // Local map stats if available
                        try {
                            var stats = map.getLocalMapStats();
                            Map<String, Object> statsMap = new LinkedHashMap<>();
                            statsMap.put("ownedEntryCount", stats.getOwnedEntryCount());
                            statsMap.put("backupEntryCount", stats.getBackupEntryCount());
                            statsMap.put("ownedEntryMemoryCost", stats.getOwnedEntryMemoryCost());
                            statsMap.put("heapCost", stats.getHeapCost());
                            statsMap.put("hits", stats.getHits());
                            statsMap.put("lastAccessTime", stats.getLastAccessTime());
                            statsMap.put("lastUpdateTime", stats.getLastUpdateTime());
                            statsMap.put("putOperationCount", stats.getPutOperationCount());
                            statsMap.put("getOperationCount", stats.getGetOperationCount());
                            statsMap.put("removeOperationCount", stats.getRemoveOperationCount());

                            var nearCacheStats = stats.getNearCacheStats();
                            if (nearCacheStats != null) {
                                Map<String, Object> ncStats = new LinkedHashMap<>();
                                ncStats.put("hits", nearCacheStats.getHits());
                                ncStats.put("misses", nearCacheStats.getMisses());
                                ncStats.put("ownedEntryCount", nearCacheStats.getOwnedEntryCount());
                                ncStats.put("ownedEntryMemoryCost", nearCacheStats.getOwnedEntryMemoryCost());
                                double hitRatio = nearCacheStats.getHits() + nearCacheStats.getMisses() > 0
                                        ? (double) nearCacheStats.getHits() / (nearCacheStats.getHits() + nearCacheStats.getMisses())
                                        : 0.0;
                                ncStats.put("hitRatio", Math.round(hitRatio * 10000.0) / 100.0);
                                statsMap.put("nearCache", ncStats);
                            }
                            info.put("localStats", statsMap);
                        } catch (Exception e) {
                            info.put("localStats", "unavailable (client-side stats may not be enabled)");
                        }
                        return json(uri, info);
                    } catch (Exception e) {
                        return json(uri, error(null, e));
                    }
                });
    }

    // --- hazelcast://{cluster}/vector/{name}/info ---

    private SyncResourceTemplateSpecification vectorInfo() {
        return new SyncResourceTemplateSpecification(
                new ResourceTemplate(SCHEME + "{cluster}/vector/{name}/info", "VectorCollection Info", null,
                        "Whether VectorCollection can be used on a cluster for the named collection. "
                                + "{cluster} is a cluster id, {name} the collection name.",
                        JSON, null),
                (exchange, request) -> {
                    String uri = request.uri();
                    try {
                        StructureUri parsed = StructureUri.parse(uri, "vector");
                        ClusterConnection connection = registry.resolve(parsed.cluster());
                        Support support = CapabilityRules.evaluate(
                                Capability.VECTOR_COLLECTION, connection, registry.clientFeatures());

                        Map<String, Object> info = new LinkedHashMap<>();
                        info.put("cluster", connection.id());
                        info.put("name", parsed.name());
                        info.put("available", support.isSupported());
                        info.put("message", support.isSupported()
                                ? "VectorCollection is supported on this cluster. Collection details are not "
                                        + "exposed as a resource; use the vector_* tools."
                                : "VectorCollection is not available on this cluster: " + support.reason());
                        return json(uri, info);
                    } catch (Exception e) {
                        return json(uri, error(null, e));
                    }
                });
    }

    /** A {@code hazelcast://{cluster}/{kind}/{name}/info} URI split into its parts. */
    record StructureUri(String cluster, String name) {

        static StructureUri parse(String uri, String kind) {
            String suffix = "/info";
            if (uri == null || !uri.startsWith(SCHEME) || !uri.endsWith(suffix)) {
                throw new IllegalArgumentException("Expected a URI of the form "
                        + SCHEME + "{cluster}/" + kind + "/{name}/info");
            }
            String rest = uri.substring(SCHEME.length(), uri.length() - suffix.length());
            String marker = "/" + kind + "/";
            int at = rest.indexOf(marker);
            if (at <= 0 || at + marker.length() >= rest.length()) {
                throw new IllegalArgumentException("Expected a URI of the form "
                        + SCHEME + "{cluster}/" + kind + "/{name}/info");
            }
            return new StructureUri(decode(rest.substring(0, at)), decode(rest.substring(at + marker.length())));
        }

        private static String decode(String value) {
            // percent-decoding only: '+' is a legal character in a structure name, not a space
            return URLDecoder.decode(value.replace("+", "%2B"), StandardCharsets.UTF_8);
        }
    }

    private static Map<String, Object> error(String clusterId, Exception e) {
        Map<String, Object> error = new LinkedHashMap<>();
        if (clusterId != null) {
            error.put("cluster", clusterId);
        }
        error.put("error", message(e));
        return error;
    }

    private static String message(Exception e) {
        return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
    }

    private static ReadResourceResult json(String uri, Object body) {
        String text;
        try {
            text = JsonSerializer.toJsonString(body);
        } catch (Exception e) {
            text = "{\"error\":\"could not serialize the resource\"}";
        }
        return new ReadResourceResult(List.of(new TextResourceContents(uri, JSON, text)));
    }

    private static String getSimpleType(String serviceName) {
        return switch (serviceName) {
            case "hz:impl:mapService" -> "IMap";
            case "hz:impl:queueService" -> "IQueue";
            case "hz:impl:topicService" -> "ITopic";
            case "hz:impl:reliableTopicService" -> "ReliableTopic";
            case "hz:impl:listService" -> "IList";
            case "hz:impl:setService" -> "ISet";
            case "hz:impl:multiMapService" -> "MultiMap";
            case "hz:impl:replicatedMapService" -> "ReplicatedMap";
            case "hz:impl:ringbufferService" -> "Ringbuffer";
            case "hz:impl:atomicLongService" -> "AtomicLong";
            default -> serviceName;
        };
    }
}
