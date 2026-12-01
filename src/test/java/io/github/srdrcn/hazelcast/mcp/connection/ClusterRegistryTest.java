package io.github.srdrcn.hazelcast.mcp.connection;

import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ClusterRegistryTest {

    private static ClusterSettings cluster(String id) {
        return ClientConfigFactoryTest.settings(id, "", Secret.none(), Secret.none(), TlsSettings.disabled());
    }

    private static ClusterRegistry registry(ClientFactory factory, String... ids) {
        return new ClusterRegistry(List.of(ids).stream().map(ClusterRegistryTest::cluster).toList(),
                ClusterConnectionTest.COMMUNITY, factory);
    }

    @Test
    void singleClusterIsTheDefaultTarget() {
        try (ClusterRegistry registry = registry(new ClusterConnectionTest.FakeFactory(), "only")) {
            assertEquals("only", registry.resolve(null).id());
            assertEquals("only", registry.resolve("  ").id());
            assertEquals("only", registry.resolve("only").id());
        }
    }

    @Test
    void clusterParameterIsRequiredWithSeveralClusters() {
        try (ClusterRegistry registry = registry(new ClusterConnectionTest.FakeFactory(), "core", "cache")) {
            UnknownClusterException e = assertThrows(UnknownClusterException.class, () -> registry.resolve(null));
            assertTrue(e.getMessage().contains("'cluster' is required"), e.getMessage());
            assertTrue(e.getMessage().contains("core, cache"), e.getMessage());

            assertEquals("cache", registry.resolve("cache").id());
            assertEquals("core", registry.resolve("CORE").id(), "ids are matched case-insensitively");
        }
    }

    @Test
    void unknownIdListsTheAvailableOnes() {
        try (ClusterRegistry registry = registry(new ClusterConnectionTest.FakeFactory(), "core", "cache")) {
            UnknownClusterException e = assertThrows(UnknownClusterException.class,
                    () -> registry.resolve("prod\nINJECTED"));
            assertTrue(e.getMessage().contains("Unknown cluster"), e.getMessage());
            assertTrue(e.getMessage().contains("Available cluster ids: core, cache"), e.getMessage());
            assertFalse(e.getMessage().contains("\n"), "control characters are not echoed");
        }
    }

    @Test
    void oneUnreachableClusterDoesNotAffectTheOthers() {
        ClusterConnectionTest.FakeFactory healthy = new ClusterConnectionTest.FakeFactory();
        ClientFactory factory = config -> {
            if (config.getClusterName().startsWith("down")) {
                throw new IllegalStateException("Unable to connect to any cluster.");
            }
            return healthy.create(config);
        };
        try (ClusterRegistry registry = registry(factory, "up", "down")) {
            registry.connectAll(Duration.ofSeconds(5)); // must not throw

            assertTrue(registry.resolve("up").isConnected());
            assertNotNull(registry.resolve("up").getClient());
            assertFalse(registry.resolve("down").isConnected());
            assertEquals(ClusterConnection.State.UNREACHABLE, registry.resolve("down").state());
            assertThrows(ClusterUnavailableException.class, () -> registry.resolve("down").getClient());
        }
    }

    @Test
    void anEmptyClusterListIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new ClusterRegistry(List.of(), ClusterConnectionTest.COMMUNITY, new ClusterConnectionTest.FakeFactory()));
    }

    @Test
    void clientFeaturesOfTheBundledClientAreDetected() {
        ClientFeatures features = ClientFeatures.detect();
        assertNotEquals("unknown", features.version());
        if (features.enterprise()) {
            // built with -Penterprise
            assertTrue(features.tls());
            assertTrue(features.cpSubsystem());
        } else {
            // The default build ships the Community client: no TLS, no CP, no VectorCollection.
            assertFalse(features.tls());
            assertFalse(features.cpSubsystem());
            assertFalse(features.vectorCollection());
        }
    }
}
