package io.github.srdrcn.hazelcast.mcp.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class McpServerConfigTest {

    @TempDir
    Path tempDir;

    private static final Map<String, String> NO_ENV = Map.of();

    private McpServerConfig load(String yaml, Map<String, String> env) throws IOException {
        Path file = tempDir.resolve("hazelcast-mcp.yaml");
        Files.writeString(file, yaml);
        return McpServerConfig.load(file.toString(), env::get);
    }

    private ConfigurationException loadFails(String yaml, Map<String, String> env) {
        return assertThrows(ConfigurationException.class, () -> load(yaml, env));
    }

    // --- defaults and the legacy single-cluster form -------------------------------------------

    @Test
    void defaultConfigHasExpectedValues() {
        McpServerConfig config = new McpServerConfig();

        assertEquals("dev", config.getHazelcast().getCluster().getName());
        assertEquals(1, config.getHazelcast().getCluster().getMembers().size());
        assertEquals("127.0.0.1:5701", config.getHazelcast().getCluster().getMembers().get(0));
        assertEquals("hazelcast-mcp-server", config.getMcp().getServer().getName());
        assertEquals("1.0.0", config.getMcp().getServer().getVersion());
        assertEquals("stdio", config.getMcp().getServer().getTransport());
        assertEquals("all", config.getAccess().getMode());
        assertTrue(config.getAccess().getOperations().isSql());
        assertFalse(config.getAccess().getOperations().isClear());
    }

    @Test
    void defaultConfigResolvesToOneClusterNamedDefault() {
        List<ClusterSettings> clusters = new McpServerConfig().resolveClusters();

        assertEquals(1, clusters.size());
        ClusterSettings cluster = clusters.get(0);
        assertEquals("default", cluster.id());
        assertEquals("dev", cluster.clusterName());
        assertEquals(List.of("127.0.0.1:5701"), cluster.members());
        assertEquals(Edition.COMMUNITY, cluster.edition());
        assertEquals(Duration.ofSeconds(10), cluster.connectTimeout());
        assertEquals(Duration.ofSeconds(15), cluster.retryInterval());
        assertFalse(cluster.password().isPresent());
        assertFalse(cluster.tls().enabled());
    }

    @Test
    void legacySingleClusterFormStillWorks() throws IOException {
        String yaml = """
                hazelcast:
                  cluster:
                    name: production
                    members:
                      - 10.0.0.1:5701
                      - 10.0.0.2:5701
                  security:
                    username: admin
                  tls:
                    enabled: true
                    keystore: /path/to/keystore.jks
                    truststore: /path/to/truststore.jks
                    protocol: TLSv1.2
                    mutualAuth: true
                mcp:
                  server:
                    name: test-server
                    version: 2.0.0
                  prompts:
                    - name: custom-prompt
                      description: A custom prompt
                      template: "Hello {{name}}"
                      arguments:
                        - name: name
                          description: User name
                          required: true
                          defaultValue: World
                access:
                  mode: allowlist
                  allowlist:
                    maps:
                      - session-cache
                      - user-data
                    vectors:
                      - embeddings
                  operations:
                    sql: false
                    write: true
                    clear: true
                """;
        McpServerConfig config = load(yaml, Map.of(
                "HAZELCAST_MCP_SECURITY_PASSWORD", "from-env",
                "HAZELCAST_MCP_TLS_KEYSTORE_PASSWORD", "ks-from-env",
                "HAZELCAST_MCP_TLS_TRUSTSTORE_PASSWORD", "ts-from-env"));

        assertEquals("test-server", config.getMcp().getServer().getName());
        assertEquals("2.0.0", config.getMcp().getServer().getVersion());
        assertEquals(1, config.getMcp().getPrompts().size());
        assertEquals("Hello {{name}}", config.getMcp().getPrompts().get(0).getTemplate());
        assertTrue(config.getMcp().getPrompts().get(0).getArguments().get(0).isRequired());

        List<ClusterSettings> clusters = config.resolveClusters();
        assertEquals(1, clusters.size());
        ClusterSettings cluster = clusters.get(0);
        assertEquals("default", cluster.id());
        assertEquals("production", cluster.clusterName());
        assertEquals(List.of("10.0.0.1:5701", "10.0.0.2:5701"), cluster.members());
        assertEquals("admin", cluster.username());
        assertEquals("from-env", cluster.password().reveal());
        assertTrue(cluster.tls().enabled());
        assertEquals("/path/to/keystore.jks", cluster.tls().keystore());
        assertEquals("ks-from-env", cluster.tls().keystorePassword().reveal());
        assertEquals("ts-from-env", cluster.tls().truststorePassword().reveal());
        assertEquals("TLSv1.2", cluster.tls().protocol());
        assertTrue(cluster.tls().mutualAuth());
        assertEquals("allowlist", cluster.access().getMode());
        assertEquals(2, cluster.access().getAllowlist().getMaps().size());
        assertFalse(cluster.access().getOperations().isSql());
        assertTrue(cluster.access().getOperations().isClear());
    }

    @Test
    void legacyEnvironmentOverridesApplyToTheDefaultCluster() throws IOException {
        McpServerConfig config = load("mcp:\n  server:\n    name: x\n", Map.of(
                "HAZELCAST_MCP_CLUSTER_NAME", "from-env",
                "HAZELCAST_MCP_CLUSTER_MEMBERS", "h1:5701,h2:5701",
                "HAZELCAST_MCP_TRANSPORT", "http",
                "HAZELCAST_MCP_ACCESS_MODE", "denylist"));

        ClusterSettings cluster = config.resolveClusters().get(0);
        assertEquals("from-env", cluster.clusterName());
        assertEquals(List.of("h1:5701", "h2:5701"), cluster.members());
        assertEquals("http", config.getMcp().getServer().getTransport());
        assertEquals("denylist", cluster.access().getMode());
    }

    // --- multi-cluster form ---------------------------------------------------------------------

    private static final String TWO_CLUSTERS = """
            hazelcast:
              connection:
                connectTimeoutSeconds: 7
              clusters:
                - id: core-prod
                  name: core
                  members: ["core-1:5701", "core-2:5701"]
                  edition: enterprise
                  connection:
                    connectTimeoutSeconds: 3
                    retryIntervalSeconds: 30
                  security:
                    username: mcp-reader
                  access:
                    mode: allowlist
                    allowlist:
                      maps: [customers]
                    operations:
                      write: true
                - id: cache
                  name: cache-cluster
                  members: ["cache-1:5701"]
            access:
              mode: denylist
              denylist:
                maps: [secrets]
            """;

    @Test
    void multipleClustersAreResolvedWithPerClusterSettings() throws IOException {
        McpServerConfig config = load(TWO_CLUSTERS, Map.of("HAZELCAST_MCP_CLUSTER_CORE_PROD_PASSWORD", "s3cret"));

        List<ClusterSettings> clusters = config.resolveClusters();
        assertEquals(2, clusters.size());

        ClusterSettings core = clusters.get(0);
        assertEquals("core-prod", core.id());
        assertEquals("core", core.clusterName());
        assertEquals(Edition.ENTERPRISE, core.edition());
        assertEquals("mcp-reader", core.username());
        assertEquals("s3cret", core.password().reveal());
        assertEquals(Duration.ofSeconds(3), core.connectTimeout());
        assertEquals(Duration.ofSeconds(30), core.retryInterval());
        assertEquals("allowlist", core.access().getMode());
        assertTrue(core.access().getOperations().isWrite());

        ClusterSettings cache = clusters.get(1);
        assertEquals("cache", cache.id());
        assertEquals(Edition.COMMUNITY, cache.edition());
        assertEquals(Duration.ofSeconds(7), cache.connectTimeout(), "falls back to hazelcast.connection");
        assertEquals(Duration.ofSeconds(15), cache.retryInterval(), "falls back to the built-in default");
        assertEquals("denylist", cache.access().getMode(), "falls back to the top-level access block");
        assertEquals(List.of("secrets"), cache.access().getDenylist().getMaps());
    }

    @Test
    void legacyClusterEnvironmentOverridesAreIgnoredInMultiClusterMode() throws IOException {
        McpServerConfig config = load(TWO_CLUSTERS, Map.of(
                "HAZELCAST_MCP_CLUSTER_CORE_PROD_PASSWORD", "s3cret",
                "HAZELCAST_MCP_CLUSTER_NAME", "should-be-ignored"));

        assertEquals("core", config.resolveClusters().get(0).clusterName());
    }

    @Test
    void mixingBothFormsIsRejected() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  cluster:
                    name: legacy
                  clusters:
                    - id: a
                      name: a
                      members: ["a:5701"]
                """, NO_ENV);
        assertTrue(e.getMessage().contains("one form only"), e.getMessage());
    }

    @Test
    void duplicateIdsAreRejected() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  clusters:
                    - { id: core-a, name: a, members: ["a:5701"] }
                    - { id: CORE_A, name: b, members: ["b:5701"] }
                """, NO_ENV);
        assertTrue(e.getMessage().contains("not unique"), e.getMessage());
    }

    @Test
    void invalidIdIsRejected() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  clusters:
                    - { id: "has space", name: a, members: ["a:5701"] }
                """, NO_ENV);
        assertTrue(e.getMessage().contains("is invalid"), e.getMessage());
    }

    @Test
    void clusterWithoutMembersIsRejected() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  clusters:
                    - { id: a, name: a }
                """, NO_ENV);
        assertTrue(e.getMessage().contains("member address"), e.getMessage());
    }

    @Test
    void unknownEditionIsRejected() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  clusters:
                    - { id: a, name: a, members: ["a:5701"], edition: platinum }
                """, NO_ENV);
        assertTrue(e.getMessage().contains("unknown edition"), e.getMessage());
    }

    @Test
    void outOfRangeTimeoutIsRejected() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  connection:
                    connectTimeoutSeconds: 0
                """, NO_ENV);
        assertTrue(e.getMessage().contains("connectTimeoutSeconds"), e.getMessage());
    }

    // --- secrets ---------------------------------------------------------------------------------

    @Test
    void passwordWrittenIntoTheFileIsRejectedWithoutEchoingIt() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  clusters:
                    - id: a
                      name: a
                      members: ["a:5701"]
                      security:
                        username: admin
                        password: hunter2-in-the-file
                """, NO_ENV);
        assertTrue(e.getMessage().contains("must not be written into the configuration file"), e.getMessage());
        assertTrue(e.getMessage().contains("HAZELCAST_MCP_CLUSTER_A_PASSWORD"), e.getMessage());
        assertFalse(e.getMessage().contains("hunter2"), "the secret must not appear in the error");
    }

    @Test
    void keystorePasswordWrittenIntoTheFileIsRejected() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  tls:
                    enabled: true
                    truststore: /t.jks
                    truststorePassword: changeit
                """, NO_ENV);
        assertTrue(e.getMessage().contains("truststorePassword must not be written"), e.getMessage());
        assertFalse(e.getMessage().contains("changeit"));
    }

    @Test
    void secretsCanBeReferencedByEnvironmentVariableOrFile() throws IOException {
        Path tokenFile = tempDir.resolve("token");
        Files.writeString(tokenFile, "file-token\n");
        McpServerConfig config = load("""
                hazelcast:
                  clusters:
                    - id: a
                      name: a
                      members: ["a:5701"]
                      security:
                        username: admin
                        passwordEnv: MY_OWN_VARIABLE
                    - id: b
                      name: b
                      members: ["b:5701"]
                      security:
                        tokenFile: %s
                """.formatted(tokenFile.toString().replace("\\", "/")), Map.of("MY_OWN_VARIABLE", "pw-a"));

        List<ClusterSettings> clusters = config.resolveClusters();
        assertEquals("pw-a", clusters.get(0).password().reveal());
        assertEquals("file-token", clusters.get(1).token().reveal(), "trailing newline is stripped");
    }

    @Test
    void referencedButUnsetEnvironmentVariableIsAnError() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  clusters:
                    - id: a
                      name: a
                      members: ["a:5701"]
                      security:
                        username: admin
                        passwordEnv: NOT_THERE
                """, NO_ENV);
        assertTrue(e.getMessage().contains("NOT_THERE"), e.getMessage());
        assertTrue(e.getMessage().contains("not set"), e.getMessage());
    }

    @Test
    void usernameWithoutPasswordIsAnError() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  clusters:
                    - id: a
                      name: a
                      members: ["a:5701"]
                      security:
                        username: admin
                """, NO_ENV);
        assertTrue(e.getMessage().contains("no password was provided"), e.getMessage());
    }

    @Test
    void secretNeverPrintsItsValue() {
        Secret secret = Secret.of("hunter2");
        assertEquals("[REDACTED]", secret.toString());
        assertEquals("[not set]", Secret.none().toString());
        assertFalse(("" + new McpServerConfig().resolveClusters()).contains("hunter2"));
    }

    // --- loading ---------------------------------------------------------------------------------

    @Test
    void explicitlyNamedMissingFileIsAnError() {
        ConfigurationException e = assertThrows(ConfigurationException.class,
                () -> McpServerConfig.load("/nonexistent/path.yaml"));
        assertTrue(e.getMessage().contains("not found"), e.getMessage());
    }

    @Test
    void unknownKeyIsAnErrorInsteadOfSilentDefaults() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  clusterz:
                    - { id: a, name: a, members: ["a:5701"] }
                """, NO_ENV);
        assertTrue(e.getMessage().contains("clusterz"), e.getMessage());
    }

    @Test
    void yamlSyntaxErrorDoesNotEchoFileContent() {
        ConfigurationException e = loadFails("""
                hazelcast:
                  cluster:
                    name: "unterminated-secret-looking-value
                """, NO_ENV);
        assertFalse(e.getMessage().contains("unterminated-secret-looking-value"), e.getMessage());
    }

    @Test
    void tlsConfigDefaults() {
        McpServerConfig.TlsConfig tls = new McpServerConfig.TlsConfig();
        assertFalse(tls.isEnabled());
        assertEquals("JKS", tls.getKeystoreType());
        assertEquals("JKS", tls.getTruststoreType());
        assertEquals("TLSv1.3", tls.getProtocol());
        assertFalse(tls.isMutualAuth());
    }
}
