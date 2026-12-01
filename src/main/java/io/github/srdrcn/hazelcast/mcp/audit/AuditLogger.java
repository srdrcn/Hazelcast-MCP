package io.github.srdrcn.hazelcast.mcp.audit;

import io.github.srdrcn.hazelcast.mcp.util.SqlStatementInspector;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Writes one line per tool call (and per resource read) to the dedicated logger
 * {@value #LOGGER_NAME}, so audit records can be routed and retained separately.
 *
 * <p>A record names the cluster, the tool and the target structure, plus the outcome. It never
 * contains keys, values, SQL text, query parameters or credentials: only the name of the structure
 * that was addressed and, for SQL, the statement type.
 *
 * <pre>
 * AUDIT tool=map_get cluster=core target=map:customers outcome=ok durationMs=3 session=... client=...
 * AUDIT tool=map_put cluster=cache target=map:sessions outcome=error durationMs=0 session=... client=...
 * AUDIT tool=map_get cluster=prod target=map:x outcome=rejected reason=unknown_cluster durationMs=0 ...
 * </pre>
 */
public final class AuditLogger {

    public static final String LOGGER_NAME = "hazelcast.mcp.audit";

    public static final String OUTCOME_OK = "ok";
    /** The tool ran and reported an error (including access-rule denials). */
    public static final String OUTCOME_ERROR = "error";
    /** The call was turned down before the tool ran; see {@code reason}. */
    public static final String OUTCOME_REJECTED = "rejected";

    private static final Logger AUDIT = LoggerFactory.getLogger(LOGGER_NAME);
    private static final int MAX_VALUE_LENGTH = 128;

    /** Argument that carries the structure name, per tool-name prefix, with the label used in records. */
    private static final String[][] TARGET_ARGUMENTS = {
            {"map_", "mapName", "map"},
            {"queue_", "queueName", "queue"},
            {"list_", "listName", "list"},
            {"set_", "setName", "set"},
            {"multimap_", "multiMapName", "multimap"},
            {"topic_", "topicName", "topic"},
            {"ringbuffer_", "ringbufferName", "ringbuffer"},
            {"atomic_", "name", "atomic"},
            {"vector_", "collectionName", "vector"},
    };

    private AuditLogger() {
    }

    /** Record a tool call. */
    public static void toolCall(String tool, String cluster, String target, String outcome, String reason,
                                long durationMs, McpSyncServerExchange exchange) {
        StringBuilder line = new StringBuilder("AUDIT");
        append(line, "tool", tool);
        append(line, "cluster", cluster);
        append(line, "target", target);
        append(line, "outcome", outcome);
        if (reason != null) {
            append(line, "reason", reason);
        }
        line.append(" durationMs=").append(durationMs);
        appendCaller(line, exchange);
        AUDIT.info(line.toString());
    }

    /** Record a resource read. */
    public static void resourceRead(String uri, String cluster, String outcome, McpSyncServerExchange exchange) {
        StringBuilder line = new StringBuilder("AUDIT");
        append(line, "resource", uri);
        append(line, "cluster", cluster);
        append(line, "outcome", outcome);
        appendCaller(line, exchange);
        AUDIT.info(line.toString());
    }

    /**
     * What a tool call addresses, as {@code type:name}; "-" if the tool has no single target.
     * For {@code sql_execute} this is the statement type only (e.g. {@code sql:SELECT}).
     */
    public static String target(String tool, Map<String, Object> arguments) {
        if (tool == null || arguments == null) {
            return "-";
        }
        if ("sql_execute".equals(tool)) {
            Object query = arguments.get("query");
            String keyword = query instanceof String text ? SqlStatementInspector.firstKeyword(text) : "";
            return "sql:" + (keyword.isEmpty() ? "?" : keyword);
        }
        if (tool.startsWith("sql_")) {
            Object mapping = arguments.get("mappingName");
            return mapping instanceof String name ? "mapping:" + name : "sql:mappings";
        }
        if ("list_structures".equals(tool)) {
            return "-";
        }
        for (String[] rule : TARGET_ARGUMENTS) {
            if (tool.startsWith(rule[0])) {
                Object name = arguments.get(rule[1]);
                return name instanceof String text ? rule[2] + ":" + text : rule[2] + ":?";
            }
        }
        return "-";
    }

    private static void appendCaller(StringBuilder line, McpSyncServerExchange exchange) {
        String session = "-";
        String client = "-";
        if (exchange != null) {
            try {
                if (exchange.sessionId() != null) {
                    session = exchange.sessionId();
                }
                if (exchange.getClientInfo() != null) {
                    client = exchange.getClientInfo().name() + "/" + exchange.getClientInfo().version();
                }
            } catch (RuntimeException e) {
                // caller details are best effort; the record itself must always be written
            }
        }
        append(line, "session", session);
        append(line, "client", client);
    }

    private static void append(StringBuilder line, String key, String value) {
        line.append(' ').append(key).append('=').append(encode(value));
    }

    /**
     * Make a caller-supplied value safe for a single-line record: bounded, no control characters
     * (so a crafted structure name cannot forge a second record), quoted if it contains separators.
     */
    static String encode(String value) {
        if (value == null || value.isEmpty()) {
            return "-";
        }
        String text = value.length() > MAX_VALUE_LENGTH ? value.substring(0, MAX_VALUE_LENGTH) + "..." : value;
        boolean plain = true;
        StringBuilder cleaned = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isISOControl(c) || c == ' ' || c == ' ') {
                cleaned.append('?');
                plain = false;
            } else if (c == '"' || c == '\\') {
                cleaned.append('\\').append(c);
                plain = false;
            } else {
                if (c == ' ' || c == '=') {
                    plain = false;
                }
                cleaned.append(c);
            }
        }
        return plain ? cleaned.toString() : "\"" + cleaned + "\"";
    }
}
