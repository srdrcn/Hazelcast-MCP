package io.github.srdrcn.hazelcast.mcp.integration;

import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;

import java.util.List;
import java.util.Map;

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

    static String assertError(CallToolResult result) {
        String text = text(result);
        assertTrue(Boolean.TRUE.equals(result.isError()), "Expected an error but got: " + text);
        return text;
    }
}
