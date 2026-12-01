package io.github.srdrcn.hazelcast.mcp.integration;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import io.github.srdrcn.hazelcast.mcp.audit.LogCapture;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.tools.ClusterInfoTools;
import io.github.srdrcn.hazelcast.mcp.tools.ClusterToolRouter;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.assertError;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.assertOk;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.call;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.freePort;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Loads a configuration whose credentials come from the environment and a secret file, connects
 * to a real member, has credentials rejected by it, fails against unreachable addresses, runs
 * tools, and then searches everything that was logged at DEBUG, including Hazelcast's own
 * loggers, for the secret values.
 */
class SecretsNeverLoggedIntegrationTest {

    private static final String PASSWORD = "Pa55w0rd-MUST-NOT-APPEAR-1f9c";
    private static final String OTHER_PASSWORD = "0ther-MUST-NOT-APPEAR-77ab";
    private static final String TOKEN = "t0ken-MUST-NOT-APPEAR-c3d4";

    @TempDir
    Path tempDir;

    @Test
    void noSecretReachesTheLogsOrTheToolOutput() throws Exception {
        Path tokenFile = tempDir.resolve("token");
        Files.writeString(tokenFile, TOKEN + "\n");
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
                    - id: rejected
                      name: %s
                      members: ["%s"]
                      security:
                        username: mcp-reader
                    - id: unreachable
                      name: nobody-home
                      members: ["127.0.0.1:%d"]
                      security:
                        username: mcp-reader
                        passwordEnv: SOME_OTHER_VARIABLE
                    - id: tokened
                      name: nobody-home
                      members: ["127.0.0.1:%d"]
                      security:
                        tokenFile: %s
                """.formatted(TestClusters.LEGACY_CLUSTER_NAME, TestClusters.LEGACY.getMemberAddress(),
                TestClusters.LEGACY_CLUSTER_NAME, TestClusters.LEGACY.getMemberAddress(),
                freePort(), freePort(), tokenFile.toString().replace("\\", "/")));
        Map<String, String> env = Map.of(
                "HAZELCAST_MCP_CLUSTER_REJECTED_PASSWORD", PASSWORD,
                "SOME_OTHER_VARIABLE", OTHER_PASSWORD);

        Logger hazelcastLogger = (Logger) LoggerFactory.getLogger("com.hazelcast");
        Level hazelcastLevel = hazelcastLogger.getLevel();
        hazelcastLogger.setLevel(Level.DEBUG);
        List<String> logged;
        List<String> toolOutput = new ArrayList<>();
        try (LogCapture capture = LogCapture.everything(Level.DEBUG)) {
            McpServerConfig config = McpServerConfig.load(yaml.toString(), env::get);
            List<ClusterSettings> clusters = config.resolveClusters();
            assertEquals(PASSWORD, clusters.get(1).password().reveal(), "the secret really is in use");
            assertEquals(TOKEN, clusters.get(3).token().reveal());
            toolOutput.add(clusters.toString());

            try (ClusterRegistry registry = new ClusterRegistry(clusters)) {
                registry.connectAll(Duration.ofSeconds(20));
                assertTrue(registry.resolve("legacy").isConnected());
                // A Community member has no security: it turns away a client that presents
                // username/password credentials. This is the path where the password travels
                // furthest (into the client, onto the wire, into an authentication failure).
                assertFalse(registry.resolve("rejected").isConnected());
                assertFalse(registry.resolve("unreachable").isConnected());

                List<SyncToolSpecification> tools = new ArrayList<>(new ClusterToolRouter(registry).getToolSpecifications());
                tools.addAll(new ClusterInfoTools(registry).getToolSpecifications());
                toolOutput.add(assertOk(call(tools, "list_clusters", Map.of())));
                toolOutput.add(assertOk(call(tools, "map_size", Map.of("cluster", "legacy", "mapName", "secrets-test"))));
                toolOutput.add(assertError(call(tools, "map_size", Map.of("cluster", "rejected", "mapName", "m"))));
                toolOutput.add(String.valueOf(registry.resolve("rejected").lastError()));
                toolOutput.add(assertError(call(tools, "map_size", Map.of("cluster", "unreachable", "mapName", "m"))));
                toolOutput.add(assertError(call(tools, "map_size", Map.of("cluster", "tokened", "mapName", "m"))));
                toolOutput.add(String.valueOf(registry.resolve("unreachable").lastError()));
            }
            logged = capture.messages();
        } finally {
            hazelcastLogger.setLevel(hazelcastLevel);
        }

        assertTrue(logged.size() > 20, "the capture must actually have seen the connection logs: " + logged.size());
        assertTrue(logged.stream().anyMatch(line -> line.contains("Connected to cluster 'legacy'")));
        assertTrue(logged.stream().anyMatch(line -> line.contains("Authentication failed")),
                "the authentication failure of cluster 'rejected' was logged by the Hazelcast client");
        for (String secret : List.of(PASSWORD, OTHER_PASSWORD, TOKEN)) {
            for (String line : logged) {
                assertFalse(line.contains(secret), "secret found in a log line: " + line.replace(secret, "<SECRET>"));
            }
            for (String output : toolOutput) {
                assertFalse(output.contains(secret), "secret found in tool output: " + output.replace(secret, "<SECRET>"));
            }
        }
    }
}
