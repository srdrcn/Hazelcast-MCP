package io.github.srdrcn.hazelcast.mcp.connection;

/** The target cluster cannot be used right now. The message is safe to show to the MCP client. */
public class ClusterUnavailableException extends RuntimeException {

    public ClusterUnavailableException(String message) {
        super(message);
    }
}
