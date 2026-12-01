package io.github.srdrcn.hazelcast.mcp.server;

import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** Startup behaviour that needs no cluster: the server must come up with every cluster down. */
class HazelcastMcpServerTest {

    private HazelcastMcpServer server;

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop();
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    /** HTTP transport on an ephemeral port, one cluster that nobody listens for. */
    private static McpServerConfig config(String host) throws IOException {
        McpServerConfig config = new McpServerConfig();
        config.getMcp().getServer().setTransport("http");
        config.getMcp().getServer().getHttp().setHost(host);
        config.getMcp().getServer().getHttp().setPort(0);

        McpServerConfig.ClusterEntry unreachable = new McpServerConfig.ClusterEntry();
        unreachable.setId("nowhere");
        unreachable.setName("nowhere");
        unreachable.setMembers(List.of("127.0.0.1:" + freePort()));
        McpServerConfig.ConnectionConfig connection = new McpServerConfig.ConnectionConfig();
        connection.setConnectTimeoutSeconds(1);
        connection.setRetryIntervalSeconds(60);
        unreachable.setConnection(connection);
        config.getHazelcast().setClusters(List.of(unreachable));
        return config;
    }

    private static boolean accepts(InetAddress address, int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(address, port), 1_000);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private static InetAddress nonLoopbackAddress() throws IOException {
        for (NetworkInterface nic : Collections.list(NetworkInterface.getNetworkInterfaces())) {
            if (!nic.isUp() || nic.isLoopback()) {
                continue;
            }
            for (InetAddress address : Collections.list(nic.getInetAddresses())) {
                if (address.getAddress().length == 4 && !address.isLoopbackAddress()) {
                    return address;
                }
            }
        }
        return null;
    }

    @Test
    void startsAndServesHttpWhileTheOnlyClusterIsUnreachable() throws Exception {
        server = new HazelcastMcpServer();

        server.start(config("127.0.0.1")); // must not throw, must not exit the JVM

        assertTrue(server.httpPort() > 0);
        assertTrue(accepts(InetAddress.getLoopbackAddress(), server.httpPort()));
        ClusterConnection cluster = server.registry().resolve("nowhere");
        assertEquals(ClusterConnection.State.UNREACHABLE, cluster.state());
    }

    @Test
    void httpListenerHonoursTheConfiguredHost() throws Exception {
        InetAddress external = nonLoopbackAddress();
        org.junit.jupiter.api.Assumptions.assumeTrue(external != null, "needs a non-loopback IPv4 address");

        server = new HazelcastMcpServer();
        server.start(config("127.0.0.1"));
        assertTrue(accepts(InetAddress.getLoopbackAddress(), server.httpPort()));
        assertFalse(accepts(external, server.httpPort()),
                "bound to 127.0.0.1, so it must not be reachable through " + external.getHostAddress());
        server.stop();

        server = new HazelcastMcpServer();
        server.start(config("0.0.0.0"));
        assertTrue(accepts(external, server.httpPort()), "0.0.0.0 has to be asked for explicitly, and then works");
    }

    @Test
    void loopbackIsTheDefaultBindAddress() {
        assertEquals("127.0.0.1", new McpServerConfig().getMcp().getServer().getHttp().getHost());
    }

    @Test
    void stopIsIdempotent() throws Exception {
        server = new HazelcastMcpServer();
        server.start(config("127.0.0.1"));
        int port = server.httpPort();

        server.stop();
        server.stop();

        assertFalse(accepts(InetAddress.getLoopbackAddress(), port));
    }
}
