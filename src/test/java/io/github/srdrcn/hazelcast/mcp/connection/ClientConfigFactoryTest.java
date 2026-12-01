package io.github.srdrcn.hazelcast.mcp.connection;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.ClientConnectionStrategyConfig;
import com.hazelcast.config.security.UsernamePasswordIdentityConfig;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.Edition;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.config.Secret;
import io.github.srdrcn.hazelcast.mcp.config.TlsSettings;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

public class ClientConfigFactoryTest {

    public static ClusterSettings settings(String id, String username, Secret password, Secret token, TlsSettings tls) {
        return new ClusterSettings(id, id + "-name", List.of("10.0.0.1:5701", "10.0.0.2:5701"),
                Edition.COMMUNITY, username, password, token, tls, new McpServerConfig.AccessConfig(),
                Duration.ofSeconds(4), Duration.ofSeconds(20));
    }

    @Test
    void addressesClusterNameAndBoundedConnectAreApplied() {
        ClientConfig config = ClientConfigFactory.build(
                settings("a", "", Secret.none(), Secret.none(), TlsSettings.disabled()));

        assertEquals("a-name", config.getClusterName());
        assertEquals(List.of("10.0.0.1:5701", "10.0.0.2:5701"), config.getNetworkConfig().getAddresses());
        ClientConnectionStrategyConfig strategy = config.getConnectionStrategyConfig();
        assertFalse(strategy.isAsyncStart());
        assertEquals(ClientConnectionStrategyConfig.ReconnectMode.ASYNC, strategy.getReconnectMode());
        assertEquals(4_000, strategy.getConnectionRetryConfig().getClusterConnectTimeoutMillis());
        assertNull(config.getSecurityConfig().getUsernamePasswordIdentityConfig());
        assertNull(config.getSecurityConfig().getTokenIdentityConfig());
        assertTrue(config.getNetworkConfig().getSSLConfig() == null
                || !config.getNetworkConfig().getSSLConfig().isEnabled());
    }

    @Test
    void usernamePasswordCredentialsAreApplied() {
        ClientConfig config = ClientConfigFactory.build(
                settings("a", "reader", Secret.of("pw"), Secret.none(), TlsSettings.disabled()));

        UsernamePasswordIdentityConfig identity = config.getSecurityConfig().getUsernamePasswordIdentityConfig();
        assertEquals("reader", identity.getUsername());
        assertEquals("pw", identity.getPassword());
    }

    @Test
    void tokenCredentialsAreApplied() {
        ClientConfig config = ClientConfigFactory.build(
                settings("a", "", Secret.none(), Secret.of("tok"), TlsSettings.disabled()));

        assertEquals("tok", config.getSecurityConfig().getTokenIdentityConfig().getTokenEncoded());
    }

    @Test
    void tlsPropertiesAreAppliedOnlyForConfiguredStores() {
        TlsSettings tls = new TlsSettings(true, "", Secret.none(), "JKS",
                "/etc/tls/truststore.p12", Secret.of("ts-pw"), "PKCS12", "TLSv1.3", false);
        ClientConfig config = ClientConfigFactory.build(settings("a", "", Secret.none(), Secret.none(), tls));

        assertTrue(config.getNetworkConfig().getSSLConfig().isEnabled());
        Properties props = config.getNetworkConfig().getSSLConfig().getProperties();
        assertEquals("/etc/tls/truststore.p12", props.getProperty("javax.net.ssl.trustStore"));
        assertEquals("PKCS12", props.getProperty("javax.net.ssl.trustStoreType"));
        assertEquals("ts-pw", props.getProperty("javax.net.ssl.trustStorePassword"));
        assertEquals("TLSv1.3", props.getProperty("protocol"));
        assertNull(props.getProperty("javax.net.ssl.keyStore"), "no keystore configured, none passed on");
        assertNull(props.getProperty("javax.net.ssl.mutualAuthentication"));
    }
}
