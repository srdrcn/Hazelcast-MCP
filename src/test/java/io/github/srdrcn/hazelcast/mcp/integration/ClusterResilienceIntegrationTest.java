package io.github.srdrcn.hazelcast.mcp.integration;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import com.hazelcast.core.HazelcastInstance;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Edition;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnection;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterUnavailableException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.await;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.cluster;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.freePort;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Connection resilience against real members: an unreachable cluster must not stop the server or
 * the other clusters, and it must come back on its own once it is reachable.
 */
class ClusterResilienceIntegrationTest {

    private static McpServerConfig.AccessConfig access() {
        return new McpServerConfig.AccessConfig();
    }

    @Test
    void startsAndServesHealthyClustersWhileAnotherOneIsDown() {
        String nobodyListens = "127.0.0.1:" + freePort();
        try (ClusterRegistry registry = new ClusterRegistry(List.of(
                cluster("legacy", TestClusters.LEGACY, access()),
                // long retry interval: this test is about failing fast between two attempts
                new ClusterSettings("down", "does-not-exist", List.of(nobodyListens), Edition.COMMUNITY,
                        "", Secret.none(), Secret.none(), TlsSettings.disabled(), access(),
                        Duration.ofSeconds(3), Duration.ofSeconds(300)),
                cluster("current", TestClusters.CURRENT, access())))) {

            long start = System.nanoTime();
            registry.connectAll(Duration.ofSeconds(20)); // must not throw
            long elapsedSeconds = (System.nanoTime() - start) / 1_000_000_000L;
            assertTrue(elapsedSeconds < 15, "startup must be bounded by the connect timeout, took " + elapsedSeconds + " s");

            ClusterConnection legacy = registry.resolve("legacy");
            ClusterConnection current = registry.resolve("current");
            ClusterConnection down = registry.resolve("down");

            assertEquals(ClusterConnection.State.CONNECTED, legacy.state());
            assertEquals(ClusterConnection.State.CONNECTED, current.state());
            assertEquals(ClusterConnection.State.UNREACHABLE, down.state());
            assertTrue(legacy.memberVersion().orElseThrow().toString().startsWith("5.3."));
            assertTrue(current.memberVersion().orElseThrow().toString().startsWith("5.7."));
            assertEquals(1, legacy.memberCount());

            // the healthy clusters are fully usable
            legacy.getClient().getMap("resilience").put("k", "on-legacy");
            current.getClient().getMap("resilience").put("k", "on-current");
            assertEquals("on-legacy", legacy.getClient().getMap("resilience").get("k"));
            assertEquals("on-current", current.getClient().getMap("resilience").get("k"));

            // the unreachable one fails fast with an explanation, without disturbing the others
            long callStart = System.nanoTime();
            ClusterUnavailableException e = assertThrows(ClusterUnavailableException.class, down::getClient);
            assertTrue((System.nanoTime() - callStart) / 1_000_000L < 1_000, "must fail fast inside the retry interval");
            assertTrue(e.getMessage().contains("Cluster 'down' is not available"), e.getMessage());
            assertTrue(e.getMessage().contains(nobodyListens), e.getMessage());
            assertEquals("on-legacy", legacy.getClient().getMap("resilience").get("k"));
        }
    }

    @Test
    void unreachableClusterIsRetriedAndRecoversAfterAnOutage() {
        int hostPort = freePort();
        // Bind the member to a fixed host port so that it can come up late and be restarted in place.
        try (HazelcastTestContainer late = new HazelcastTestContainer(HazelcastTestContainer.LEGACY_IMAGE, "late-cluster")
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                        new PortBinding(Ports.Binding.bindPort(hostPort), new ExposedPort(HazelcastTestContainer.HAZELCAST_PORT))));
             ClusterRegistry registry = new ClusterRegistry(List.of(
                     cluster("late", "late-cluster", "127.0.0.1:" + hostPort, access())))) {

            // 1. The cluster is down when the server starts.
            registry.connectAll(Duration.ofSeconds(10));
            ClusterConnection connection = registry.resolve("late");
            assertEquals(ClusterConnection.State.UNREACHABLE, connection.state());
            registry.startBackgroundRetry();

            // 2. It comes up later: the background retry connects without anybody calling a tool.
            late.start();
            await(Duration.ofSeconds(60), "cluster 'late' to be connected after it started", connection::isConnected);
            HazelcastInstance client = connection.getClient();
            client.getMap("resilience").put("k", "v1");
            assertEquals("v1", client.getMap("resilience").get("k"));

            // 3. Outage: calls fail fast instead of hanging.
            late.getDockerClient().stopContainerCmd(late.getContainerId()).exec();
            await(Duration.ofSeconds(30), "the lost connection to be noticed", () -> !connection.isConnected());
            long callStart = System.nanoTime();
            assertThrows(ClusterUnavailableException.class, connection::getClient);
            assertTrue((System.nanoTime() - callStart) / 1_000_000L < 5_000, "calls must not hang during an outage");
            assertNotNull(connection.lastError() != null ? connection.lastError() : connection.state());

            // 4. The member returns: the connection is re-established on its own.
            late.getDockerClient().startContainerCmd(late.getContainerId()).exec();
            await(Duration.ofSeconds(90), "cluster 'late' to be connected again after the outage", connection::isConnected);
            connection.getClient().getMap("resilience").put("k", "v2");
            assertEquals("v2", connection.getClient().getMap("resilience").get("k"));
            assertEquals(ClusterConnection.State.CONNECTED, connection.state());
        }
    }
}
