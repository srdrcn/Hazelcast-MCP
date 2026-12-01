package io.github.srdrcn.hazelcast.mcp.config;

import java.util.Locale;

/** Hazelcast edition a cluster's members run. It cannot be read through the client, so it is configured. */
public enum Edition {
    COMMUNITY,
    ENTERPRISE;

    public static Edition parse(String value, String where) {
        if (value == null || value.isBlank()) {
            return COMMUNITY;
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "community", "ce", "os", "open-source" -> COMMUNITY;
            case "enterprise", "ee" -> ENTERPRISE;
            default -> throw new ConfigurationException(where + ": unknown edition '" + value
                    + "'. Use 'community' or 'enterprise'.");
        };
    }

    public String label() {
        return name().toLowerCase(Locale.ROOT);
    }
}
