package io.github.srdrcn.hazelcast.mcp.config;

import java.time.Duration;
import java.util.List;

/**
 * Fully resolved, validated settings of one target cluster.
 *
 * @param id             identifier used in the {@code cluster} tool parameter and in resource URIs
 * @param clusterName    Hazelcast cluster name the members were started with
 * @param members        member addresses (host:port)
 * @param edition        edition the members run (configured, not detected)
 * @param username       optional username for username/password authentication
 * @param password       password for {@code username}
 * @param token          optional token for token authentication
 * @param tls            TLS settings
 * @param access         access rules that apply to this cluster
 * @param connectTimeout how long one connection attempt may take
 * @param retryInterval  minimum pause between two connection attempts to an unreachable cluster
 */
public record ClusterSettings(
        String id,
        String clusterName,
        List<String> members,
        Edition edition,
        String username,
        Secret password,
        Secret token,
        TlsSettings tls,
        McpServerConfig.AccessConfig access,
        Duration connectTimeout,
        Duration retryInterval
) {
    public ClusterSettings {
        members = List.copyOf(members);
    }
}
