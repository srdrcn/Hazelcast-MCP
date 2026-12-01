package io.github.srdrcn.hazelcast.mcp.connection;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Cluster;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.LifecycleEvent;
import com.hazelcast.core.LifecycleListener;
import com.hazelcast.core.LifecycleService;
import com.hazelcast.version.MemberVersion;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ClusterConnectionTest {

    public static final ClientFeatures COMMUNITY = new ClientFeatures("5.7.0", false, false, false);
    public static final ClientFeatures ENTERPRISE = new ClientFeatures("5.7.0", true, true, true);

    /** A scripted stand-in for HazelcastClient.newHazelcastClient(). */
    public static final class FakeFactory implements ClientFactory {
        public final List<ClientConfig> configs = new ArrayList<>();
        public final List<HazelcastInstance> clients = new ArrayList<>();
        final List<LifecycleService> lifecycles = new ArrayList<>();
        public RuntimeException failure;
        public String[] memberVersions = {"5.3.8"};

        @Override
        public HazelcastInstance create(ClientConfig config) {
            configs.add(config);
            if (failure != null) {
                throw failure;
            }
            HazelcastInstance client = mock(HazelcastInstance.class);
            LifecycleService lifecycle = mock(LifecycleService.class);
            when(lifecycle.isRunning()).thenReturn(true);
            when(client.getLifecycleService()).thenReturn(lifecycle);
            Cluster cluster = mock(Cluster.class);
            Set<Member> members = new LinkedHashSet<>();
            for (String version : memberVersions) {
                Member member = mock(Member.class);
                when(member.getVersion()).thenReturn(MemberVersion.of(version));
                members.add(member);
            }
            when(cluster.getMembers()).thenReturn(members);
            when(client.getCluster()).thenReturn(cluster);
            clients.add(client);
            lifecycles.add(lifecycle);
            return client;
        }

        /** Deliver a lifecycle event to the listener registered for the n-th created client. */
        void fire(int clientIndex, LifecycleEvent.LifecycleState state) {
            LifecycleListener listener = (LifecycleListener) configs.get(clientIndex)
                    .getListenerConfigs().get(0).getImplementation();
            listener.stateChanged(new LifecycleEvent(state));
        }
    }

    private static ClusterSettings settings() {
        return ClientConfigFactoryTest.settings("core", "", Secret.none(), Secret.none(), TlsSettings.disabled());
    }

    @Test
    void nothingIsConnectedUntilFirstUse() {
        FakeFactory factory = new FakeFactory();
        ClusterConnection connection = new ClusterConnection(settings(), COMMUNITY, factory);

        assertTrue(factory.configs.isEmpty(), "the constructor must not connect");
        assertEquals(ClusterConnection.State.NOT_CONNECTED, connection.state());
        assertFalse(connection.isConnected());
        assertEquals(0, connection.memberCount());
        assertTrue(connection.memberVersion().isEmpty());
    }

    @Test
    void firstUseConnectsAndLaterUsesReuseTheClient() {
        FakeFactory factory = new FakeFactory();
        ClusterConnection connection = new ClusterConnection(settings(), COMMUNITY, factory);

        HazelcastInstance first = connection.getClient();
        HazelcastInstance second = connection.getClient();

        assertSame(first, second);
        assertEquals(1, factory.configs.size());
        assertEquals(ClusterConnection.State.CONNECTED, connection.state());
        assertNull(connection.lastError());
        assertEquals(1, connection.memberCount());
    }

    @Test
    void lowestMemberVersionIsReported() {
        FakeFactory factory = new FakeFactory();
        factory.memberVersions = new String[]{"5.4.0", "5.3.2", "5.5.0"};
        ClusterConnection connection = new ClusterConnection(settings(), COMMUNITY, factory);
        connection.connect();

        assertEquals("5.3.2", connection.memberVersion().orElseThrow().toString());
        assertEquals(3, connection.memberCount());
    }

    @Test
    void connectWaitsForTheMemberListSoThatTheVersionIsKnown() {
        // Like the real client: the member list arrives a moment after the client was created.
        FakeFactory factory = new FakeFactory();
        ClientFactory lateMembers = config -> {
            HazelcastInstance client = factory.create(config);
            Set<Member> real = client.getCluster().getMembers();
            java.util.concurrent.atomic.AtomicInteger calls = new java.util.concurrent.atomic.AtomicInteger();
            when(client.getCluster().getMembers()).thenAnswer(invocation ->
                    calls.incrementAndGet() <= 3 ? Set.of() : real);
            return client;
        };
        ClusterConnection connection = new ClusterConnection(settings(), COMMUNITY, lateMembers);

        assertTrue(connection.connect());

        assertEquals("5.3.8", connection.memberVersion().orElseThrow().toString());
        assertEquals(1, connection.memberCount());
    }

    @Test
    void aClusterWhoseMembersNeverShowUpStaysConnectedWithAnUnknownVersion() {
        FakeFactory factory = new FakeFactory();
        factory.memberVersions = new String[0];
        ClusterConnection connection = new ClusterConnection(settings(), COMMUNITY, factory);
        connection.memberListWait = java.time.Duration.ofMillis(100);

        assertTrue(connection.connect());

        assertTrue(connection.isConnected());
        assertTrue(connection.memberVersion().isEmpty());
    }

    @Test
    void failedAttemptIsReportedAndRetriedOnlyAfterTheRetryInterval() {
        FakeFactory factory = new FakeFactory();
        factory.failure = new IllegalStateException("Unable to connect to any cluster.");
        AtomicLong clock = new AtomicLong(1);
        ClusterConnection connection = new ClusterConnection(settings(), COMMUNITY, factory, clock::get);

        ClusterUnavailableException first = assertThrows(ClusterUnavailableException.class, connection::getClient);
        assertTrue(first.getMessage().contains("Cluster 'core' is not available"), first.getMessage());
        assertTrue(first.getMessage().contains("10.0.0.1:5701"), first.getMessage());
        assertTrue(first.getMessage().contains("retries every 20 s"), first.getMessage());
        assertEquals(ClusterConnection.State.UNREACHABLE, connection.state());
        assertEquals(1, factory.configs.size());

        // within the retry interval (20 s): fail fast, no new attempt
        clock.addAndGet(19_000_000_000L);
        assertThrows(ClusterUnavailableException.class, connection::getClient);
        assertFalse(connection.connectIfDue());
        assertEquals(1, factory.configs.size());

        // interval elapsed and the cluster is back: the next call connects
        clock.addAndGet(2_000_000_000L);
        factory.failure = null;
        assertNotNull(connection.getClient());
        assertEquals(2, factory.configs.size());
        assertEquals(ClusterConnection.State.CONNECTED, connection.state());
        assertNull(connection.lastError());
    }

    @Test
    void lostConnectionFailsFastWhileTheClientReconnects() {
        FakeFactory factory = new FakeFactory();
        ClusterConnection connection = new ClusterConnection(settings(), COMMUNITY, factory);
        connection.getClient();

        factory.fire(0, LifecycleEvent.LifecycleState.CLIENT_DISCONNECTED);

        assertEquals(ClusterConnection.State.RECONNECTING, connection.state());
        ClusterUnavailableException e = assertThrows(ClusterUnavailableException.class, connection::getClient);
        assertTrue(e.getMessage().contains("re-established"), e.getMessage());
        assertEquals(1, factory.configs.size(), "no second client while the first one is reconnecting");
        assertEquals("5.3.8", connection.memberVersion().orElseThrow().toString(), "last known version is kept");

        factory.fire(0, LifecycleEvent.LifecycleState.CLIENT_CONNECTED);
        assertEquals(ClusterConnection.State.CONNECTED, connection.state());
        assertNotNull(connection.getClient());
    }

    @Test
    void aClientThatGaveUpIsReplacedByAFreshOne() {
        FakeFactory factory = new FakeFactory();
        AtomicLong clock = new AtomicLong(1);
        ClusterConnection connection = new ClusterConnection(settings(), COMMUNITY, factory, clock::get);
        HazelcastInstance first = connection.getClient();

        // Hazelcast gave up reconnecting and shut the client down
        factory.fire(0, LifecycleEvent.LifecycleState.CLIENT_DISCONNECTED);
        factory.fire(0, LifecycleEvent.LifecycleState.SHUTDOWN);
        when(factory.lifecycles.get(0).isRunning()).thenReturn(false);
        clock.addAndGet(21_000_000_000L);

        HazelcastInstance second = connection.getClient();
        assertNotSame(first, second);
        assertEquals(2, factory.configs.size());
        assertEquals(ClusterConnection.State.CONNECTED, connection.state());
    }

    @Test
    void tlsWithACommunityClientIsRejectedWithAnExplanation() {
        FakeFactory factory = new FakeFactory();
        TlsSettings tls = new TlsSettings(true, "", Secret.none(), "JKS", "/t.jks", Secret.none(), "JKS", "TLSv1.3", false);
        ClusterSettings settings = ClientConfigFactoryTest.settings("secure", "", Secret.none(), Secret.none(), tls);

        ClusterConnection community = new ClusterConnection(settings, COMMUNITY, factory);
        ClusterUnavailableException e = assertThrows(ClusterUnavailableException.class, community::getClient);
        assertTrue(e.getMessage().contains("requires the Hazelcast Enterprise client"), e.getMessage());
        assertTrue(factory.configs.isEmpty(), "no pointless connection attempt");

        ClusterConnection enterprise = new ClusterConnection(settings, ENTERPRISE, factory);
        assertNotNull(enterprise.getClient());
    }

    @Test
    void secretsAreBlankedOutOfErrorMessages() {
        FakeFactory factory = new FakeFactory();
        factory.failure = new IllegalStateException("auth failed for reader/hunter2 with token tok-123\nsecond line");
        ClusterSettings settings = ClientConfigFactoryTest.settings(
                "core", "reader", Secret.of("hunter2"), Secret.none(), TlsSettings.disabled());
        ClusterConnection connection = new ClusterConnection(settings, COMMUNITY, factory);

        ClusterUnavailableException e = assertThrows(ClusterUnavailableException.class, connection::getClient);
        assertFalse(e.getMessage().contains("hunter2"), e.getMessage());
        assertFalse(connection.lastError().contains("hunter2"));
        assertFalse(connection.lastError().contains("\n"));
        assertTrue(connection.lastError().contains("[REDACTED]"));
    }

    @Test
    void closeShutsTheClientDownAndStopsFurtherAttempts() {
        FakeFactory factory = new FakeFactory();
        ClusterConnection connection = new ClusterConnection(settings(), COMMUNITY, factory);
        HazelcastInstance client = connection.getClient();

        connection.close();
        connection.close();

        verify(client).shutdown();
        assertFalse(connection.isConnected());
        assertFalse(connection.connect());
        assertEquals(1, factory.configs.size());
    }
}
