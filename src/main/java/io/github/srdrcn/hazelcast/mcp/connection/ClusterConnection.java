package io.github.srdrcn.hazelcast.mcp.connection;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Member;
import com.hazelcast.config.ListenerConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.LifecycleEvent;
import com.hazelcast.core.LifecycleListener;
import com.hazelcast.version.MemberVersion;
import io.github.srdrcn.hazelcast.mcp.access.AccessController;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * The connection to one cluster. Connections are lazy and independent of each other: nothing is
 * connected in the constructor, a cluster that is down never blocks another one, and an unreachable
 * cluster is retried no more often than its retry interval.
 *
 * <p>Life cycle of the underlying Hazelcast client:
 * <ol>
 *   <li>{@link #connect()} makes one blocking attempt, bounded by the cluster's connect timeout.</li>
 *   <li>If an established connection drops, the Hazelcast client reconnects on its own in the
 *       background for the same period; meanwhile calls fail fast ({@link State#RECONNECTING}).</li>
 *   <li>If that fails too the client shuts down, and the next due attempt creates a new one.</li>
 * </ol>
 */
public class ClusterConnection implements AutoCloseable {

    /** Connection state as reported by {@code list_clusters}. */
    public enum State {
        /** No connection attempt has been made yet. */
        NOT_CONNECTED,
        CONNECTED,
        /** The connection was lost and the client is reconnecting in the background. */
        RECONNECTING,
        /** The last attempt failed; it is retried after the retry interval. */
        UNREACHABLE
    }

    private static final Logger logger = LoggerFactory.getLogger(ClusterConnection.class);
    private static final int MAX_ERROR_LENGTH = 300;

    private final ClusterSettings settings;
    private final AccessController accessController;
    private final ClientFeatures clientFeatures;
    private final ClientFactory clientFactory;
    private final LongSupplier nanoClock;

    private final Object connectLock = new Object();
    private volatile HazelcastInstance client;
    private volatile Link link;
    private volatile boolean attempted;
    private volatile long lastAttemptNanos;
    private volatile String lastError;
    private volatile MemberVersion lastKnownVersion;
    private volatile boolean closed;
    /** How long connect() waits for the first member list; shortened in tests. */
    Duration memberListWait;

    public ClusterConnection(ClusterSettings settings, ClientFeatures clientFeatures, ClientFactory clientFactory) {
        this(settings, clientFeatures, clientFactory, System::nanoTime);
    }

    ClusterConnection(ClusterSettings settings, ClientFeatures clientFeatures, ClientFactory clientFactory,
                      LongSupplier nanoClock) {
        this.settings = settings;
        this.accessController = new AccessController(settings.access(), settings.id());
        this.clientFeatures = clientFeatures;
        this.clientFactory = clientFactory;
        this.nanoClock = nanoClock;
        Duration cap = Duration.ofSeconds(10);
        this.memberListWait = settings.connectTimeout().compareTo(cap) < 0 ? settings.connectTimeout() : cap;
    }

    public String id() {
        return settings.id();
    }

    public ClusterSettings settings() {
        return settings;
    }

    /** Access rules of this cluster. */
    public AccessController accessController() {
        return accessController;
    }

    /**
     * The connected client, connecting first if this cluster is due for an attempt.
     *
     * @throws ClusterUnavailableException if the cluster cannot be used right now
     */
    public HazelcastInstance getClient() {
        HazelcastInstance usable = usableClient();
        if (usable != null) {
            return usable;
        }
        if (!isReconnecting() && retryDue()) {
            connect();
            usable = usableClient();
            if (usable != null) {
                return usable;
            }
        }
        throw new ClusterUnavailableException(describeUnavailable());
    }

    /** Attempt to connect if not connected and the retry interval has elapsed. Never throws. */
    public boolean connectIfDue() {
        if (usableClient() != null) {
            return true;
        }
        return !isReconnecting() && retryDue() && connect();
    }

    /**
     * Make one connection attempt now unless already connected. Blocks for at most the connect
     * timeout. Never throws: the outcome is visible through {@link #state()} and {@link #lastError()}.
     *
     * @return whether the cluster is connected afterwards
     */
    public boolean connect() {
        synchronized (connectLock) {
            if (closed) {
                return false;
            }
            if (usableClient() != null) {
                return true;
            }
            HazelcastInstance stale = client;
            if (stale != null) {
                if (stale.getLifecycleService().isRunning()) {
                    return false; // the Hazelcast client is still reconnecting on its own
                }
                client = null;
                link = null;
            }

            attempted = true;
            lastAttemptNanos = nanoClock.getAsLong();

            if (settings.tls().enabled() && !clientFeatures.tls()) {
                lastError = "TLS is enabled for this cluster, but this server runs the Hazelcast "
                        + clientFeatures.editionLabel() + " client " + clientFeatures.version()
                        + ". Cluster TLS requires the Hazelcast Enterprise client jar.";
                logger.warn("Cannot connect to cluster '{}': {}", settings.id(), lastError);
                return false;
            }

            logger.info("Connecting to cluster '{}' (Hazelcast cluster name '{}') at {} (timeout {} s)",
                    settings.id(), settings.clusterName(), settings.members(),
                    settings.connectTimeout().toSeconds());
            Link newLink = new Link();
            try {
                ClientConfig config = ClientConfigFactory.build(settings);
                config.addListenerConfig(new ListenerConfig(newLink));
                HazelcastInstance created = clientFactory.create(config);
                awaitMemberList(created);
                newLink.connected = true;
                link = newLink;
                client = created;
                lastError = null;
                Optional<MemberVersion> version = memberVersion();
                logger.info("Connected to cluster '{}': {} member(s), version {}", settings.id(),
                        memberCount(), version.map(MemberVersion::toString).orElse("unknown"));
                return true;
            } catch (Exception e) {
                lastError = describeFailure(e);
                logger.warn("Could not connect to cluster '{}': {}", settings.id(), lastError);
                return false;
            } finally {
                // The retry interval is a pause between attempts, so it counts from the end of this one.
                lastAttemptNanos = nanoClock.getAsLong();
            }
        }
    }

    /**
     * The client can return from its constructor a moment before the member list has arrived.
     * The member version drives the capability checks, so wait (briefly, bounded) until at least
     * one member is visible instead of reporting a connected cluster with an unknown version.
     */
    private void awaitMemberList(HazelcastInstance created) {
        long deadline = System.nanoTime() + memberListWait.toNanos();
        while (true) {
            try {
                if (!created.getCluster().getMembers().isEmpty()) {
                    return;
                }
            } catch (RuntimeException e) {
                return;
            }
            if (System.nanoTime() >= deadline) {
                logger.warn("Cluster '{}' is connected but no member is visible yet; its version is unknown "
                        + "until the member list arrives", settings.id());
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    public State state() {
        if (usableClient() != null) {
            return State.CONNECTED;
        }
        if (isReconnecting()) {
            return State.RECONNECTING;
        }
        return attempted ? State.UNREACHABLE : State.NOT_CONNECTED;
    }

    public boolean isConnected() {
        return usableClient() != null;
    }

    /** Why the cluster is not connected, or {@code null}. Never contains a secret. */
    public String lastError() {
        return isConnected() ? null : lastError;
    }

    /**
     * Lowest version among the members. While disconnected this is the last version seen, if any.
     * (A client cannot ask for the "cluster version"; member versions are what it can see.)
     */
    public Optional<MemberVersion> memberVersion() {
        HazelcastInstance usable = usableClient();
        if (usable != null) {
            try {
                MemberVersion lowest = null;
                for (Member member : usable.getCluster().getMembers()) {
                    MemberVersion version = member.getVersion();
                    if (version != null && !version.isUnknown()
                            && (lowest == null || version.compareTo(lowest) < 0)) {
                        lowest = version;
                    }
                }
                if (lowest != null) {
                    lastKnownVersion = lowest;
                }
            } catch (RuntimeException e) {
                // fall through to the last known version
            }
        }
        return Optional.ofNullable(lastKnownVersion);
    }

    /** Number of members currently visible, 0 while disconnected. */
    public int memberCount() {
        HazelcastInstance usable = usableClient();
        if (usable == null) {
            return 0;
        }
        try {
            Set<Member> members = usable.getCluster().getMembers();
            return members.size();
        } catch (RuntimeException e) {
            return 0;
        }
    }

    @Override
    public void close() {
        synchronized (connectLock) {
            closed = true;
            HazelcastInstance current = client;
            client = null;
            link = null;
            if (current != null) {
                try {
                    current.shutdown();
                } catch (RuntimeException e) {
                    logger.warn("Error while closing the connection to cluster '{}': {}",
                            settings.id(), e.getClass().getSimpleName());
                }
            }
        }
    }

    private HazelcastInstance usableClient() {
        HazelcastInstance current = client;
        Link currentLink = link;
        if (current != null && currentLink != null && currentLink.connected
                && current.getLifecycleService().isRunning()) {
            return current;
        }
        return null;
    }

    private boolean isReconnecting() {
        HazelcastInstance current = client;
        return current != null && current.getLifecycleService().isRunning() && usableClient() == null;
    }

    private boolean retryDue() {
        return !attempted || nanoClock.getAsLong() - lastAttemptNanos >= settings.retryInterval().toNanos();
    }

    private String describeUnavailable() {
        String prefix = "Cluster '" + settings.id() + "' is not available: ";
        if (isReconnecting()) {
            return prefix + "the connection was lost and is being re-established in the background. "
                    + "Try again shortly.";
        }
        String reason = lastError != null ? lastError : "no connection has been established yet.";
        return prefix + reason + " The server retries every " + settings.retryInterval().toSeconds()
                + " s; other clusters are not affected.";
    }

    private String describeFailure(Exception e) {
        String message = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        if (message.contains("Unable to connect to any cluster")) {
            message = "no member at " + settings.members() + " accepted the connection within "
                    + settings.connectTimeout().toSeconds() + " s (check the addresses, the cluster name '"
                    + settings.clusterName() + "' and the credentials).";
        }
        return sanitize(message);
    }

    /** One line, bounded length, and with every configured secret blanked out. */
    private String sanitize(String message) {
        String result = message;
        for (Secret secret : new Secret[]{settings.password(), settings.token(),
                settings.tls().keystorePassword(), settings.tls().truststorePassword()}) {
            if (secret.isPresent()) {
                result = result.replace(secret.reveal(), "[REDACTED]");
            }
        }
        result = result.replaceAll("[\\r\\n\\t]+", " ").trim();
        return result.length() > MAX_ERROR_LENGTH ? result.substring(0, MAX_ERROR_LENGTH) + "..." : result;
    }

    /** Tracks whether one particular client instance currently has a cluster connection. */
    private static final class Link implements LifecycleListener {
        private volatile boolean connected;

        @Override
        public void stateChanged(LifecycleEvent event) {
            switch (event.getState()) {
                case CLIENT_CONNECTED -> connected = true;
                case CLIENT_DISCONNECTED, SHUTTING_DOWN, SHUTDOWN -> connected = false;
                default -> { }
            }
        }
    }
}
