package io.github.srdrcn.hazelcast.mcp.integration;

import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Edition;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Small helpers shared by the integration tests. */
final class IntegrationTestSupport {

    private IntegrationTestSupport() {
    }

    static CallToolResult call(List<McpServerFeatures.SyncToolSpecification> specs,
                               String tool, Map<String, Object> args) {
        McpServerFeatures.SyncToolSpecification spec = specs.stream()
                .filter(s -> s.tool().name().equals(tool))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Tool not registered: " + tool));
        return spec.callHandler().apply(null, new CallToolRequest(tool, args));
    }

    static String text(CallToolResult result) {
        return ((TextContent) result.content().get(0)).text();
    }

    static String assertOk(CallToolResult result) {
        String text = text(result);
        assertFalse(Boolean.TRUE.equals(result.isError()), "Expected success but got error: " + text);
        return text;
    }

    /** Poll until the condition holds; fail with {@code description} after {@code timeout}. */
    static void await(Duration timeout, String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out after " + timeout.toSeconds() + " s waiting for: " + description);
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while waiting for: " + description);
            }
        }
    }

    /** A TCP port that is free right now (nothing listens on it). */
    static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Settings for a test cluster with short timeouts so outage tests stay fast. */
    static ClusterSettings cluster(String id, String clusterName, String memberAddress,
                                   McpServerConfig.AccessConfig access) {
        return new ClusterSettings(id, clusterName, List.of(memberAddress), Edition.COMMUNITY,
                "", Secret.none(), Secret.none(), TlsSettings.disabled(), access,
                Duration.ofSeconds(3), Duration.ofSeconds(2));
    }

    static ClusterSettings cluster(String id, HazelcastTestContainer container,
                                   McpServerConfig.AccessConfig access) {
        return cluster(id, container.getClusterName(), container.getMemberAddress(), access);
    }

    static String assertError(CallToolResult result) {
        String text = text(result);
        assertTrue(Boolean.TRUE.equals(result.isError()), "Expected an error but got: " + text);
        return text;
    }
}
