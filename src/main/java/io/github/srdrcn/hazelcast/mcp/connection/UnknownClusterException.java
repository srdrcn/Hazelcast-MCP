package io.github.srdrcn.hazelcast.mcp.connection;

/** The request named a cluster id that is not configured, or named none when several exist. */
public class UnknownClusterException extends RuntimeException {

    public UnknownClusterException(String message) {
        super(message);
    }
}
