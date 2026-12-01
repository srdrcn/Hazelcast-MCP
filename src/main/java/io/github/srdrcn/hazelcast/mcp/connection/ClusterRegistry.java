package io.github.srdrcn.hazelcast.mcp.connection;

import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * All configured clusters, keyed by id. Owns the background work that keeps connections alive:
 * an initial parallel connect and a periodic retry of clusters that are not connected.
 * Neither ever fails the server; a cluster that is down simply stays unavailable until it is back.
 */
public class ClusterRegistry implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(ClusterRegistry.class);

    private final Map<String, ClusterConnection> connections = new LinkedHashMap<>();
    private final ClientFeatures clientFeatures;
    private final ExecutorService connectExecutor;
    private ScheduledExecutorService retryScheduler;

    public ClusterRegistry(List<ClusterSettings> clusters) {
        this(clusters, ClientFeatures.detect(), ClientFactory.HAZELCAST);
    }

    public ClusterRegistry(List<ClusterSettings> clusters, ClientFeatures clientFeatures,
                           ClientFactory clientFactory) {
        this(clusters, clientFeatures, clientFactory, null);
    }

    /**
     * @param memberListWait how long a connect waits for the first member list; {@code null} for the
     *                       default (the connect timeout, at most 10 s). Tests shorten it.
     */
    public ClusterRegistry(List<ClusterSettings> clusters, ClientFeatures clientFeatures,
                           ClientFactory clientFactory, Duration memberListWait) {
        if (clusters.isEmpty()) {
            throw new IllegalArgumentException("At least one cluster must be configured");
        }
        this.clientFeatures = clientFeatures;
        for (ClusterSettings settings : clusters) {
            ClusterConnection connection = new ClusterConnection(settings, clientFeatures, clientFactory);
            if (memberListWait != null) {
                connection.memberListWait = memberListWait;
            }
            connections.put(settings.id(), connection);
        }
        this.connectExecutor = Executors.newCachedThreadPool(daemonThreads("hazelcast-mcp-connect"));
    }

    public ClientFeatures clientFeatures() {
        return clientFeatures;
    }

    public int size() {
        return connections.size();
    }

    /** Configured cluster ids, in configuration order. */
    public List<String> ids() {
        return List.copyOf(connections.keySet());
    }

    public Collection<ClusterConnection> all() {
        return Collections.unmodifiableCollection(connections.values());
    }

    /**
     * Find the cluster a request addresses.
     *
     * @param requestedId the {@code cluster} argument; may be {@code null} or blank only when exactly
     *                    one cluster is configured
     * @throws UnknownClusterException with the list of valid ids
     */
    public ClusterConnection resolve(String requestedId) {
        if (requestedId == null || requestedId.isBlank()) {
            if (connections.size() == 1) {
                return connections.values().iterator().next();
            }
            throw new UnknownClusterException("Parameter 'cluster' is required because "
                    + connections.size() + " clusters are configured. Available cluster ids: "
                    + String.join(", ", connections.keySet()));
        }
        String id = requestedId.trim();
        ClusterConnection exact = connections.get(id);
        if (exact != null) {
            return exact;
        }
        for (Map.Entry<String, ClusterConnection> entry : connections.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(id)) {
                return entry.getValue();
            }
        }
        throw new UnknownClusterException("Unknown cluster '" + printable(id)
                + "'. Available cluster ids: " + String.join(", ", connections.keySet()));
    }

    /**
     * Try to connect to every cluster in parallel and wait until all attempts have finished or
     * {@code maxWait} has passed, whichever comes first. Failures are recorded, not thrown.
     */
    public void connectAll(Duration maxWait) {
        List<Future<?>> attempts = new ArrayList<>();
        for (ClusterConnection connection : connections.values()) {
            attempts.add(connectExecutor.submit(connection::connect));
        }
        long deadline = System.nanoTime() + maxWait.toNanos();
        for (Future<?> attempt : attempts) {
            try {
                attempt.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                // still running or failed: the cluster stays unavailable until a later retry succeeds
            }
        }
    }

    /** Keep retrying clusters that are not connected, each at its own retry interval. */
    public synchronized void startBackgroundRetry() {
        if (retryScheduler != null) {
            return;
        }
        long periodSeconds = connections.values().stream()
                .mapToLong(c -> c.settings().retryInterval().toSeconds())
                .min().orElse(15);
        retryScheduler = Executors.newSingleThreadScheduledExecutor(daemonThreads("hazelcast-mcp-retry"));
        retryScheduler.scheduleWithFixedDelay(() -> {
            for (ClusterConnection connection : connections.values()) {
                if (!connection.isConnected()) {
                    try {
                        connectExecutor.submit(connection::connectIfDue);
                    } catch (RuntimeException e) {
                        logger.debug("Retry not scheduled for cluster '{}': {}", connection.id(), e.toString());
                    }
                }
            }
        }, periodSeconds, Math.max(1, periodSeconds), TimeUnit.SECONDS);
    }

    @Override
    public synchronized void close() {
        if (retryScheduler != null) {
            retryScheduler.shutdownNow();
            retryScheduler = null;
        }
        connectExecutor.shutdownNow();
        for (ClusterConnection connection : connections.values()) {
            connection.close();
        }
    }

    /** Keep attacker-controlled text from breaking log lines or flooding error messages. */
    private static String printable(String value) {
        String cleaned = value.replaceAll("[\\p{Cntrl}]", "?");
        return cleaned.length() > 80 ? cleaned.substring(0, 80) + "..." : cleaned;
    }

    private static ThreadFactory daemonThreads(String prefix) {
        AtomicInteger counter = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + "-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }
}
