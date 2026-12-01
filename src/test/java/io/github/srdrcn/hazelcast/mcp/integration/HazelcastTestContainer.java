package io.github.srdrcn.hazelcast.mcp.integration;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.core.HazelcastInstance;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

/**
 * Testcontainers-based single-member Hazelcast cluster for integration tests.
 *
 * <p>Two member versions are used: the oldest supported line (5.3) and the newest 5.x
 * Community release. Both images can be overridden with system properties, e.g.
 * {@code -Dhazelcast.test.legacyImage=hazelcast/hazelcast:5.3.0}.
 */
public class HazelcastTestContainer extends GenericContainer<HazelcastTestContainer> {

    /** Oldest supported member line. */
    public static final String LEGACY_IMAGE =
            System.getProperty("hazelcast.test.legacyImage", "hazelcast/hazelcast:5.3.8");
    /** Newest 5.x Community member. */
    public static final String CURRENT_IMAGE =
            System.getProperty("hazelcast.test.currentImage", "hazelcast/hazelcast:5.7.0");

    public static final int HAZELCAST_PORT = 5701;

    private final String clusterName;

    public HazelcastTestContainer(String image, String clusterName) {
        super(DockerImageName.parse(image));
        this.clusterName = clusterName;
        withExposedPorts(HAZELCAST_PORT);
        withEnv("HZ_CLUSTERNAME", clusterName);
        waitingFor(Wait.forLogMessage(".*is STARTED.*", 1)
                .withStartupTimeout(Duration.ofSeconds(120)));
    }

    public String getClusterName() {
        return clusterName;
    }

    /** Mapped host port of the member. */
    public int getHazelcastPort() {
        return getMappedPort(HAZELCAST_PORT);
    }

    /** Member address in host:port format, as seen from the test JVM. */
    public String getMemberAddress() {
        return getHost() + ":" + getHazelcastPort();
    }

    /** A plain Hazelcast client connected to this container (caller shuts it down). */
    public HazelcastInstance createClient() {
        ClientConfig config = new ClientConfig();
        config.setClusterName(clusterName);
        config.getNetworkConfig().addAddress(getMemberAddress());
        config.getConnectionStrategyConfig()
                .getConnectionRetryConfig()
                .setClusterConnectTimeoutMillis(20_000);
        return HazelcastClient.newHazelcastClient(config);
    }
}
