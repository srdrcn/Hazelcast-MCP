package io.github.srdrcn.hazelcast.mcp.config;

/**
 * A secret value (password, token, keystore password) resolved from the environment or a mounted
 * secret file. It never prints its content: {@link #toString()} is safe to log.
 */
public final class Secret {

    private static final Secret NONE = new Secret(null);

    private final String value;

    private Secret(String value) {
        this.value = value;
    }

    public static Secret of(String value) {
        return value == null || value.isEmpty() ? NONE : new Secret(value);
    }

    public static Secret none() {
        return NONE;
    }

    public boolean isPresent() {
        return value != null;
    }

    /** The actual value. Only hand this to the Hazelcast client configuration, never to a logger. */
    public String reveal() {
        return value;
    }

    @Override
    public String toString() {
        return value != null ? "[REDACTED]" : "[not set]";
    }
}
