package io.github.srdrcn.hazelcast.mcp.config;

/**
 * The configuration file or environment is invalid. Startup must stop: running with a config the
 * operator did not intend is worse than not running. Messages never contain secret values.
 */
public class ConfigurationException extends RuntimeException {

    public ConfigurationException(String message) {
        super(message);
    }
}
