package io.github.srdrcn.hazelcast.mcp.connection;

import com.hazelcast.instance.BuildInfo;
import com.hazelcast.instance.BuildInfoProvider;

/**
 * What the Hazelcast client jar on the classpath can do. One client jar serves every configured
 * cluster, so some features depend on that jar rather than on the cluster:
 *
 * <ul>
 *   <li>cluster TLS needs the Enterprise client;</li>
 *   <li>CP Subsystem structures (AtomicLong) need the Enterprise client, or a Community client
 *       older than 5.5 (the Community client dropped CP in 5.5);</li>
 *   <li>VectorCollection needs the Enterprise client (the class is not in the Community jar).</li>
 * </ul>
 *
 * @param version          client version, e.g. "5.7.0"
 * @param enterprise       whether this is the Enterprise client build
 * @param cpSubsystem      whether CP data structures can be used through this client
 * @param vectorCollection whether the VectorCollection API is on the classpath
 */
public record ClientFeatures(String version, boolean enterprise, boolean cpSubsystem, boolean vectorCollection) {

    /** Cluster TLS is an Enterprise client feature. */
    public boolean tls() {
        return enterprise;
    }

    public String editionLabel() {
        return enterprise ? "Enterprise" : "Community";
    }

    /** Inspect the client jar that is actually on the classpath. */
    public static ClientFeatures detect() {
        String version = "unknown";
        boolean enterprise = false;
        try {
            BuildInfo buildInfo = BuildInfoProvider.getBuildInfo();
            version = buildInfo.getVersion();
            enterprise = buildInfo.isEnterprise();
        } catch (RuntimeException | LinkageError e) {
            // Internal API moved: fall back to the conservative answer (Community).
        }
        boolean cp = enterprise || classPresent("com.hazelcast.client.cp.internal.CPSubsystemImpl");
        boolean vector = classPresent("com.hazelcast.vector.VectorCollection");
        return new ClientFeatures(version, enterprise, cp, vector);
    }

    private static boolean classPresent(String name) {
        try {
            Class.forName(name, false, ClientFeatures.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException | LinkageError e) {
            return false;
        }
    }
}
