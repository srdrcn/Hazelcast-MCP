package io.github.srdrcn.hazelcast.mcp.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The configuration files shipped with the repository (example, container images, OpenShift
 * ConfigMap) must load and must stay read-only by default. Keeps the documentation honest.
 */
class ExampleConfigurationsTest {

    private static final Path ROOT = Path.of("").toAbsolutePath();

    @TempDir
    Path tempDir;

    @Test
    void exampleConfigurationLoads() {
        McpServerConfig config = McpServerConfig.load(ROOT.resolve("hazelcast-mcp.example.yaml").toString(),
                Map.of("HAZELCAST_MCP_CLUSTER_PAYMENTS_PASSWORD", "from-secret")::get);

        List<ClusterSettings> clusters = config.resolveClusters();
        assertEquals(List.of("core", "payments", "cache"), clusters.stream().map(ClusterSettings::id).toList());
        assertEquals("http", config.getMcp().getServer().getTransport());
        assertEquals("127.0.0.1", config.getMcp().getServer().getHttp().getHost());

        ClusterSettings core = clusters.get(0);
        assertEquals(Edition.COMMUNITY, core.edition());
        assertFalse(core.access().getOperations().isWrite(), "falls back to the read-only top-level block");

        ClusterSettings payments = clusters.get(1);
        assertEquals("mcp-reader", payments.username());
        assertEquals("from-secret", payments.password().reveal());
        assertEquals(5, payments.connectTimeout().toSeconds());
        assertEquals("allowlist", payments.access().getMode());
        assertFalse(payments.access().getOperations().isWrite());

        ClusterSettings cache = clusters.get(2);
        assertTrue(cache.access().getOperations().isWrite(), "the only cluster with writes switched on");
        assertFalse(cache.access().getOperations().isClear());
    }

    @Test
    void exampleConfigurationNeedsThePasswordFromTheEnvironment() {
        ConfigurationException e = assertThrows(ConfigurationException.class, () ->
                McpServerConfig.load(ROOT.resolve("hazelcast-mcp.example.yaml").toString(), name -> null));
        assertTrue(e.getMessage().contains("HAZELCAST_MCP_CLUSTER_PAYMENTS_PASSWORD"), e.getMessage());
    }

    @Test
    void containerConfigurationsLoadAndAreReadOnly() {
        for (String file : List.of("docker/hazelcast-mcp-docker.yaml", "src/main/resources/hazelcast-mcp.yaml")) {
            McpServerConfig config = McpServerConfig.load(ROOT.resolve(file).toString(), name -> null);
            ClusterSettings only = config.resolveClusters().get(0);
            assertEquals("default", only.id(), file);
            assertFalse(only.access().getOperations().isWrite(), file);
            assertFalse(only.access().getOperations().isClear(), file);
        }

        McpServerConfig compose = McpServerConfig.load(ROOT.resolve("docker/hazelcast-mcp-compose.yaml").toString(), name -> null);
        List<ClusterSettings> clusters = compose.resolveClusters();
        assertEquals(List.of("legacy", "current"), clusters.stream().map(ClusterSettings::id).toList());
        assertFalse(clusters.get(0).access().getOperations().isWrite());
        assertTrue(clusters.get(1).access().getOperations().isWrite());
    }

    @Test
    void openShiftConfigMapHoldsAValidConfigurationWithoutSecrets() throws IOException {
        ObjectMapper yaml = new ObjectMapper(new YAMLFactory());
        JsonNode configMap = yaml.readTree(ROOT.resolve("deploy/openshift/configmap.yaml").toFile());
        String embedded = configMap.get("data").get("hazelcast-mcp.yaml").asText();
        Path file = tempDir.resolve("hazelcast-mcp.yaml");
        Files.writeString(file, embedded);

        McpServerConfig config = McpServerConfig.load(file.toString(),
                Map.of("HAZELCAST_MCP_CLUSTER_PAYMENTS_PASSWORD", "from-secret")::get);

        assertEquals("0.0.0.0", config.getMcp().getServer().getHttp().getHost());
        assertEquals(8080, config.getMcp().getServer().getHttp().getPort());
        for (ClusterSettings cluster : config.resolveClusters()) {
            assertFalse(cluster.access().getOperations().isWrite(), cluster.id() + " must be read-only");
        }

        // The Deployment injects exactly the variable the ConfigMap's cluster needs, from the Secret.
        JsonNode deployment = yaml.readTree(ROOT.resolve("deploy/openshift/deployment.yaml").toFile());
        JsonNode container = deployment.at("/spec/template/spec/containers/0");
        boolean passwordFromSecret = false;
        for (JsonNode env : container.get("env")) {
            if (env.get("name").asText().equals("HAZELCAST_MCP_CLUSTER_PAYMENTS_PASSWORD")) {
                passwordFromSecret = env.at("/valueFrom/secretKeyRef/name").asText().equals("hazelcast-mcp-credentials");
            }
        }
        assertTrue(passwordFromSecret);
        assertTrue(container.at("/securityContext/readOnlyRootFilesystem").asBoolean());
        assertFalse(container.at("/securityContext/allowPrivilegeEscalation").asBoolean());
        assertEquals(8080, container.at("/ports/0/containerPort").asInt());
    }
}
