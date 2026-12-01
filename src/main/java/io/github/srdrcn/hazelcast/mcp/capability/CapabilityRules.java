package io.github.srdrcn.hazelcast.mcp.capability;

import com.hazelcast.version.MemberVersion;
import io.github.srdrcn.hazelcast.mcp.config.Edition;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFeatures;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnection;

import java.util.EnumMap;
import java.util.Map;

/**
 * Decides which capabilities a cluster offers, from three inputs:
 * the lowest member version (read from the members), the edition (configured, because a client
 * cannot detect it) and the features of the client jar on the classpath.
 *
 * <pre>
 * Capability                         Members                           Client jar
 * ---------------------------------  --------------------------------  ---------------------------------
 * Map/Queue/List/Set/MultiMap/       5.3+, any edition                 any
 *   Topic/Ringbuffer
 * SQL                                5.3+, any edition (Jet must be    any
 *                                    enabled on the members; checked
 *                                    when a statement runs)
 * AtomicLong (CP Subsystem)          5.3 - 5.4 any edition;            must contain CP: Enterprise client,
 *                                    5.5+ Enterprise only              or Community client older than 5.5
 * VectorCollection                   5.5+ Enterprise only              Enterprise client (API not in the
 *                                                                      Community jar)
 * </pre>
 */
public final class CapabilityRules {

    private CapabilityRules() {
    }

    /** Evaluate a capability for a cluster in its current state. */
    public static Support evaluate(Capability capability, ClusterConnection connection, ClientFeatures client) {
        return evaluate(capability, connection.memberVersion().orElse(null),
                connection.settings().edition(), client);
    }

    /** Evaluate every capability for a cluster in its current state. */
    public static Map<Capability, Support> evaluateAll(ClusterConnection connection, ClientFeatures client) {
        Map<Capability, Support> result = new EnumMap<>(Capability.class);
        for (Capability capability : Capability.values()) {
            result.put(capability, evaluate(capability, connection, client));
        }
        return result;
    }

    /**
     * @param memberVersion lowest member version, or {@code null} if the cluster has never been connected
     */
    public static Support evaluate(Capability capability, MemberVersion memberVersion, Edition edition,
                                   ClientFeatures client) {
        // 1. Things no cluster version can change: what the client jar can do, and the edition.
        if (capability == Capability.ATOMIC_LONG && !client.cpSubsystem()) {
            return Support.unsupported("AtomicLong needs CP Subsystem support in the client, which the bundled "
                    + "Hazelcast " + client.editionLabel() + " client " + client.version() + " does not have "
                    + "(the Community client dropped CP in 5.5). The server must be built with the Hazelcast "
                    + "Enterprise client jar.");
        }
        if (capability == Capability.VECTOR_COLLECTION) {
            if (!client.vectorCollection()) {
                return Support.unsupported("VectorCollection needs the Hazelcast Enterprise client jar; the "
                        + "bundled " + client.editionLabel() + " client " + client.version()
                        + " does not contain the VectorCollection API.");
            }
            if (edition != Edition.ENTERPRISE) {
                return Support.unsupported("VectorCollection requires Hazelcast Enterprise 5.5 or newer.");
            }
        }

        // 2. Everything else depends on the member version.
        if (memberVersion == null || memberVersion.isUnknown()) {
            return Support.unknown("the member version is not known yet because the cluster has not been "
                    + "connected.");
        }
        if (isBefore(memberVersion, 5, 3)) {
            return Support.unsupported("this server supports Hazelcast 5.3 and newer.");
        }
        if (capability == Capability.ATOMIC_LONG && !isBefore(memberVersion, 5, 5) && edition != Edition.ENTERPRISE) {
            return Support.unsupported("AtomicLong (CP Subsystem) is an Enterprise-only feature from "
                    + "Hazelcast 5.5 on.");
        }
        if (capability == Capability.VECTOR_COLLECTION && isBefore(memberVersion, 5, 5)) {
            return Support.unsupported("VectorCollection requires Hazelcast Enterprise 5.5 or newer.");
        }
        return Support.SUPPORTED;
    }

    private static boolean isBefore(MemberVersion version, int major, int minor) {
        return version.getMajor() < major || (version.getMajor() == major && version.getMinor() < minor);
    }
}
