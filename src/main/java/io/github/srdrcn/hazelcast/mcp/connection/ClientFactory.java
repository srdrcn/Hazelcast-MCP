package io.github.srdrcn.hazelcast.mcp.connection;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.core.HazelcastInstance;

/** Creates the Hazelcast client for a cluster. Replaced by a fake in unit tests. */
@FunctionalInterface
public interface ClientFactory {

    /** Blocks until connected or until the configured cluster connect timeout elapses. */
    HazelcastInstance create(ClientConfig config);

    ClientFactory HAZELCAST = HazelcastClient::newHazelcastClient;
}
