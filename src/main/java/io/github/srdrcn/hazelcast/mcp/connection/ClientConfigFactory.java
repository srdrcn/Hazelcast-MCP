package io.github.srdrcn.hazelcast.mcp.connection;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.ClientConnectionStrategyConfig;
import com.hazelcast.config.SSLConfig;
import com.hazelcast.config.security.TokenIdentityConfig;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;

import java.nio.charset.StandardCharsets;
import java.util.Properties;

/** Builds the Hazelcast {@link ClientConfig} for one cluster. */
public final class ClientConfigFactory {

    private ClientConfigFactory() {
    }

    public static ClientConfig build(ClusterSettings settings) {
        ClientConfig config = new ClientConfig();
        config.setClusterName(settings.clusterName());
        config.addLabel("hazelcast-mcp-server");
        // Route Hazelcast's own logging through SLF4J/logback like the rest of the server.
        config.setProperty("hazelcast.logging.type", "slf4j");
        for (String member : settings.members()) {
            config.getNetworkConfig().addAddress(member);
        }

        if (!settings.username().isEmpty()) {
            config.getSecurityConfig().setUsernamePasswordIdentityConfig(
                    settings.username(), settings.password().reveal());
        } else if (settings.token().isPresent()) {
            config.getSecurityConfig().setTokenIdentityConfig(
                    new TokenIdentityConfig(settings.token().reveal().getBytes(StandardCharsets.UTF_8)));
        }

        TlsSettings tls = settings.tls();
        if (tls.enabled()) {
            Properties props = new Properties();
            if (!tls.keystore().isEmpty()) {
                props.setProperty("javax.net.ssl.keyStore", tls.keystore());
                props.setProperty("javax.net.ssl.keyStoreType", tls.keystoreType());
                if (tls.keystorePassword().isPresent()) {
                    props.setProperty("javax.net.ssl.keyStorePassword", tls.keystorePassword().reveal());
                }
            }
            if (!tls.truststore().isEmpty()) {
                props.setProperty("javax.net.ssl.trustStore", tls.truststore());
                props.setProperty("javax.net.ssl.trustStoreType", tls.truststoreType());
                if (tls.truststorePassword().isPresent()) {
                    props.setProperty("javax.net.ssl.trustStorePassword", tls.truststorePassword().reveal());
                }
            }
            if (!tls.protocol().isEmpty()) {
                props.setProperty("protocol", tls.protocol());
            }
            if (tls.mutualAuth()) {
                props.setProperty("javax.net.ssl.mutualAuthentication", "REQUIRED");
            }
            config.getNetworkConfig().setSSLConfig(new SSLConfig().setEnabled(true).setProperties(props));
        }

        // One bounded, blocking attempt per connect. If an established connection drops, the client
        // keeps reconnecting in the background for the same period while calls fail fast (ASYNC)
        // instead of hanging; after that it shuts down and ClusterConnection starts a fresh attempt.
        long timeoutMillis = settings.connectTimeout().toMillis();
        ClientConnectionStrategyConfig strategy = config.getConnectionStrategyConfig();
        strategy.setAsyncStart(false);
        strategy.setReconnectMode(ClientConnectionStrategyConfig.ReconnectMode.ASYNC);
        strategy.getConnectionRetryConfig().setClusterConnectTimeoutMillis(timeoutMillis);
        return config;
    }
}
