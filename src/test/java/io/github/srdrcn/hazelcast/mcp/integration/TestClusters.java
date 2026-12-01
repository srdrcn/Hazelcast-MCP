package io.github.srdrcn.hazelcast.mcp.integration;

import org.testcontainers.lifecycle.Startables;

/**
 * Two long-lived single-member clusters shared by all integration tests in the JVM:
 * a 5.3 member and a current 5.x member, running at the same time.
 *
 * <p>Started once on first use (singleton-container pattern) and removed by Testcontainers'
 * Ryuk when the JVM exits. Tests must use their own structure names to stay independent.
 */
public final class TestClusters {

    public static final String LEGACY_CLUSTER_NAME = "legacy-cluster";
    public static final String CURRENT_CLUSTER_NAME = "current-cluster";

    public static final HazelcastTestContainer LEGACY =
            new HazelcastTestContainer(HazelcastTestContainer.LEGACY_IMAGE, LEGACY_CLUSTER_NAME);
    public static final HazelcastTestContainer CURRENT =
            new HazelcastTestContainer(HazelcastTestContainer.CURRENT_IMAGE, CURRENT_CLUSTER_NAME);

    static {
        Startables.deepStart(LEGACY, CURRENT).join();
    }

    private TestClusters() {
    }
}
