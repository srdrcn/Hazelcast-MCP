package io.github.srdrcn.hazelcast.mcp.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Edition;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFactory;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFeatures;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.tools.ClusterInfoTools;
import io.github.srdrcn.hazelcast.mcp.tools.ClusterToolRouter;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.assertError;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.assertOk;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.call;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.cluster;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Capabilities derived from real member versions: a 5.3 and a 5.7 Community member behind one server.
 */
class ClusterCapabilitiesIntegrationTest {

    private static McpServerConfig.AccessConfig writable() {
        McpServerConfig.AccessConfig access = new McpServerConfig.AccessConfig();
        access.getOperations().setWrite(true);
        return access;
    }

    private static ClusterRegistry registry(ClientFeatures clientFeatures) {
        return new ClusterRegistry(List.of(
                cluster("legacy", TestClusters.LEGACY, writable()),
                cluster("current", TestClusters.CURRENT, writable())),
                clientFeatures, ClientFactory.HAZELCAST);
    }

    private static List<String> strings(JsonNode array) {
        List<String> values = new ArrayList<>();
        array.forEach(node -> values.add(node.asText()));
        return values;
    }

    @Test
    void listClustersReportsVersionEditionMembersAndCapabilitiesOfBothClusters() throws Exception {
        Assumptions.assumeFalse(ClientFeatures.detect().enterprise(), "expectations are for the Community client");
        try (ClusterRegistry registry = registry(ClientFeatures.detect())) {
            registry.connectAll(Duration.ofSeconds(20));

            String json = assertOk(call(new ClusterInfoTools(registry).getToolSpecifications(), "list_clusters", Map.of()));
            JsonNode root = new ObjectMapper().readTree(json);

            assertEquals(2, root.get("clusterCount").asInt());
            assertEquals("community", root.get("client").get("edition").asText());
            assertTrue(root.get("client").get("version").asText().startsWith("5.7."));

            JsonNode legacy = root.get("clusters").get(0);
            assertEquals("legacy", legacy.get("id").asText());
            assertEquals(TestClusters.LEGACY_CLUSTER_NAME, legacy.get("clusterName").asText());
            assertEquals("CONNECTED", legacy.get("status").asText());
            assertTrue(legacy.get("version").asText().startsWith("5.3."), legacy.toString());
            assertEquals("community", legacy.get("edition").asText());
            assertEquals(1, legacy.get("memberCount").asInt());

            JsonNode current = root.get("clusters").get(1);
            assertEquals("current", current.get("id").asText());
            assertTrue(current.get("version").asText().startsWith("5.7."), current.toString());
            assertEquals(1, current.get("memberCount").asInt());

            for (JsonNode cluster : List.of(legacy, current)) {
                assertEquals(List.of("map", "sql", "queue", "list", "set", "multimap", "topic", "ringbuffer"),
                        strings(cluster.get("capabilities")));
                assertTrue(cluster.get("unsupportedCapabilities").has("atomic_long"));
                assertTrue(cluster.get("unsupportedCapabilities").has("vector_collection"));
            }
        }
    }

    @Test
    void toolsThatNoClusterSupportsAreNotRegisteredWithTheCommunityClient() {
        Assumptions.assumeFalse(ClientFeatures.detect().enterprise(), "expectations are for the Community client");
        try (ClusterRegistry registry = registry(ClientFeatures.detect())) {
            registry.connectAll(Duration.ofSeconds(20));

            List<String> names = new ClusterToolRouter(registry).getToolSpecifications().stream()
                    .map(s -> s.tool().name()).toList();

            assertEquals(48, names.size());
            assertTrue(names.stream().noneMatch(n -> n.startsWith("atomic_") || n.startsWith("vector_")), names.toString());
        }
    }

    /**
     * The capability check itself, against the versions the real members report. A client that
     * claims CP and vector support is simulated so that the version/edition rules decide.
     */
    @Test
    void unsupportedCallsNameTheRealMemberVersionAndEdition() {
        ClientFeatures pretendEnterpriseClient = new ClientFeatures("5.7.0", true, true, true);
        try (ClusterRegistry registry = registry(pretendEnterpriseClient)) {
            List<SyncToolSpecification> tools = new ClusterToolRouter(registry).getToolSpecifications();
            assertTrue(tools.stream().anyMatch(s -> s.tool().name().equals("atomic_get")),
                    "AtomicLong tools are published: a 5.3 cluster of any edition supports them");

            // AtomicLong on the Community 5.7 member: Enterprise-only since 5.5
            String atomic = assertError(call(tools, "atomic_get", Map.of("cluster", "current", "name", "counter")));
            assertTrue(atomic.contains("'atomic_get' is not supported on cluster 'current'"), atomic);
            assertTrue(atomic.matches("(?s).*\\(Hazelcast 5\\.7\\.\\d+, community edition\\).*"), atomic);
            assertTrue(atomic.contains("Enterprise-only"), atomic);

            // VectorCollection: both clusters are configured as Community, so no version could ever
            // make it work and the tools are not even published.
            assertTrue(tools.stream().noneMatch(s -> s.tool().name().startsWith("vector_")));

            // the same server keeps serving what both clusters do support
            assertOk(call(tools, "map_put", Map.of("cluster", "legacy", "mapName", "caps", "key", "k", "value", 1)));
            assertOk(call(tools, "map_put", Map.of("cluster", "current", "mapName", "caps", "key", "k", "value", 1)));
        }
    }

    /**
     * A cluster declared as Enterprise whose members turn out to be 5.3: vector tools are published
     * (the version is unknown until the first connection) and then rejected with the real version.
     */
    @Test
    void vectorCollectionIsRejectedOnceTheRealVersionIsKnown() {
        ClientFeatures pretendEnterpriseClient = new ClientFeatures("5.7.0", true, true, true);
        ClusterSettings declaredEnterprise = new ClusterSettings("legacy-ee", TestClusters.LEGACY_CLUSTER_NAME,
                List.of(TestClusters.LEGACY.getMemberAddress()), Edition.ENTERPRISE, "", Secret.none(), Secret.none(),
                TlsSettings.disabled(), writable(), Duration.ofSeconds(5), Duration.ofSeconds(5));
        try (ClusterRegistry registry = new ClusterRegistry(List.of(declaredEnterprise),
                pretendEnterpriseClient, ClientFactory.HAZELCAST)) {
            List<SyncToolSpecification> tools = new ClusterToolRouter(registry).getToolSpecifications();

            String error = assertError(call(tools, "vector_get", Map.of("collectionName", "docs", "key", "k")));

            assertTrue(error.contains("'vector_get' is not supported on cluster 'legacy-ee'"), error);
            assertTrue(error.matches("(?s).*\\(Hazelcast 5\\.3\\.\\d+, enterprise edition\\).*"), error);
            assertTrue(error.contains("requires Hazelcast Enterprise 5.5 or newer"), error);
        }
    }

    @Test
    void sqlOnAClusterWithJetDisabledGivesAnUnderstandableError() {
        try (HazelcastTestContainer noJet = new HazelcastTestContainer(HazelcastTestContainer.LEGACY_IMAGE, "no-jet-cluster")
                .withEnv("HZ_JET_ENABLED", "false")) {
            noJet.start();
            try (ClusterRegistry registry = new ClusterRegistry(List.of(cluster("nojet", noJet, writable())))) {
                List<SyncToolSpecification> tools = new ClusterToolRouter(registry).getToolSpecifications();

                String error = assertError(call(tools, "sql_execute", Map.of("query", "SELECT 1")));
                assertTrue(error.contains("SQL is not available on this cluster because the Jet engine is disabled"), error);
                assertTrue(assertError(call(tools, "sql_show_mappings", Map.of())).contains("Jet engine is disabled"));

                // everything that is not SQL still works on that cluster
                assertOk(call(tools, "map_put", Map.of("mapName", "no-jet", "key", "k", "value", 1)));
                assertTrue(assertOk(call(tools, "map_size", Map.of("mapName", "no-jet"))).contains("1"));
            }
        }
    }
}
