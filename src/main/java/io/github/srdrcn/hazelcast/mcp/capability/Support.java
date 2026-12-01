package io.github.srdrcn.hazelcast.mcp.capability;

/**
 * Whether a capability can be used on a cluster.
 *
 * @param status the verdict
 * @param reason why it is unsupported or undetermined; {@code null} when supported
 */
public record Support(Status status, String reason) {

    public enum Status {
        SUPPORTED,
        UNSUPPORTED,
        /** The member version is not known yet (the cluster has never been connected). */
        UNKNOWN
    }

    public static final Support SUPPORTED = new Support(Status.SUPPORTED, null);

    public static Support unsupported(String reason) {
        return new Support(Status.UNSUPPORTED, reason);
    }

    public static Support unknown(String reason) {
        return new Support(Status.UNKNOWN, reason);
    }

    public boolean isSupported() {
        return status == Status.SUPPORTED;
    }

    public boolean isUnsupported() {
        return status == Status.UNSUPPORTED;
    }
}
