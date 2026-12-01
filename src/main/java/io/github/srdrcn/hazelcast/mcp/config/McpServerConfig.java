package io.github.srdrcn.hazelcast.mcp.config;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * Configuration model for the Hazelcast MCP Server, loaded from hazelcast-mcp.yaml plus environment
 * variables.
 *
 * <p>Target clusters are declared under {@code hazelcast.clusters} (a list). The older single-cluster
 * form ({@code hazelcast.cluster} / {@code hazelcast.security} / {@code hazelcast.tls}) still works and
 * is treated as one cluster with the id {@value #DEFAULT_CLUSTER_ID}.
 *
 * <p>Secrets (passwords, tokens, keystore passwords) are never read from the YAML file: they come
 * from environment variables or mounted secret files. {@link #resolveClusters()} turns the raw model
 * into validated {@link ClusterSettings}.
 */
public class McpServerConfig {

    private static final Logger logger = LoggerFactory.getLogger(McpServerConfig.class);
    private static final String DEFAULT_CONFIG_FILE = "hazelcast-mcp.yaml";
    private static final String ENV_PREFIX = "HAZELCAST_MCP_";

    /** Id given to the cluster of the legacy single-cluster configuration form. */
    public static final String DEFAULT_CLUSTER_ID = "default";

    public static final int DEFAULT_CONNECT_TIMEOUT_SECONDS = 10;
    public static final int DEFAULT_RETRY_INTERVAL_SECONDS = 15;

    private static final Pattern CLUSTER_ID_PATTERN = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]{0,62}");
    private static final Set<String> ACCESS_MODES = Set.of("all", "allowlist", "denylist");

    private HazelcastConfig hazelcast = new HazelcastConfig();
    private McpConfig mcp = new McpConfig();
    private AccessConfig access = new AccessConfig();

    /** Where environment variables are read from; replaced in tests. */
    @JsonIgnore
    private Function<String, String> env = System::getenv;

    // --- Nested config classes ---

    public static class HazelcastConfig {
        private ClusterConfig cluster = new ClusterConfig();
        private SecurityConfig security = new SecurityConfig();
        private TlsConfig tls = new TlsConfig();
        private SerializationConfig serialization = new SerializationConfig();
        private ConnectionConfig connection = new ConnectionConfig();
        private List<ClusterEntry> clusters = new ArrayList<>();

        /** True once any legacy single-cluster key was present in the file. */
        @JsonIgnore
        private boolean legacyDeclared;

        public ClusterConfig getCluster() { return cluster; }
        public void setCluster(ClusterConfig cluster) {
            this.cluster = cluster != null ? cluster : new ClusterConfig();
            this.legacyDeclared = true;
        }
        public SecurityConfig getSecurity() { return security; }
        public void setSecurity(SecurityConfig security) {
            this.security = security != null ? security : new SecurityConfig();
            this.legacyDeclared = true;
        }
        public TlsConfig getTls() { return tls; }
        public void setTls(TlsConfig tls) {
            this.tls = tls != null ? tls : new TlsConfig();
            this.legacyDeclared = true;
        }
        public SerializationConfig getSerialization() { return serialization; }
        public void setSerialization(SerializationConfig serialization) { this.serialization = serialization; }
        public ConnectionConfig getConnection() { return connection; }
        public void setConnection(ConnectionConfig connection) {
            this.connection = connection != null ? connection : new ConnectionConfig();
        }
        public List<ClusterEntry> getClusters() { return clusters; }
        public void setClusters(List<ClusterEntry> clusters) {
            this.clusters = clusters != null ? clusters : new ArrayList<>();
        }
        @JsonIgnore
        public boolean isLegacyDeclared() { return legacyDeclared; }
    }

    /** Legacy single-cluster block ({@code hazelcast.cluster}). */
    public static class ClusterConfig {
        private String name = "dev";
        private List<String> members = List.of("127.0.0.1:5701");
        private String edition = "community";

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public List<String> getMembers() { return members; }
        public void setMembers(List<String> members) { this.members = members; }
        public String getEdition() { return edition; }
        public void setEdition(String edition) { this.edition = edition; }
    }

    /** One entry of {@code hazelcast.clusters}. */
    public static class ClusterEntry {
        private String id = "";
        private String name = "";
        private List<String> members = List.of();
        private String edition = "community";
        private SecurityConfig security = new SecurityConfig();
        private TlsConfig tls = new TlsConfig();
        private AccessConfig access;          // null = use the top-level 'access' block
        private ConnectionConfig connection;  // null = use 'hazelcast.connection'

        public String getId() { return id; }
        public void setId(String id) { this.id = id; }
        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public List<String> getMembers() { return members; }
        public void setMembers(List<String> members) { this.members = members != null ? members : List.of(); }
        public String getEdition() { return edition; }
        public void setEdition(String edition) { this.edition = edition; }
        public SecurityConfig getSecurity() { return security; }
        public void setSecurity(SecurityConfig security) {
            this.security = security != null ? security : new SecurityConfig();
        }
        public TlsConfig getTls() { return tls; }
        public void setTls(TlsConfig tls) { this.tls = tls != null ? tls : new TlsConfig(); }
        public AccessConfig getAccess() { return access; }
        public void setAccess(AccessConfig access) { this.access = access; }
        public ConnectionConfig getConnection() { return connection; }
        public void setConnection(ConnectionConfig connection) { this.connection = connection; }
    }

    /** Connection tuning; {@code null} fields fall back to the enclosing level, then to the defaults. */
    public static class ConnectionConfig {
        private Integer connectTimeoutSeconds;
        private Integer retryIntervalSeconds;

        public Integer getConnectTimeoutSeconds() { return connectTimeoutSeconds; }
        public void setConnectTimeoutSeconds(Integer connectTimeoutSeconds) {
            this.connectTimeoutSeconds = connectTimeoutSeconds;
        }
        public Integer getRetryIntervalSeconds() { return retryIntervalSeconds; }
        public void setRetryIntervalSeconds(Integer retryIntervalSeconds) {
            this.retryIntervalSeconds = retryIntervalSeconds;
        }
    }

    /**
     * Cluster credentials. {@code password} and {@code token} exist only so that a value written into
     * the YAML file can be detected and rejected; use the {@code *Env} / {@code *File} references.
     */
    public static class SecurityConfig {
        private String username = "";
        private String password = "";
        private String passwordEnv = "";
        private String passwordFile = "";
        private String token = "";
        private String tokenEnv = "";
        private String tokenFile = "";

        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }
        public String getPassword() { return password; }
        public void setPassword(String password) { this.password = password; }
        public String getPasswordEnv() { return passwordEnv; }
        public void setPasswordEnv(String passwordEnv) { this.passwordEnv = passwordEnv; }
        public String getPasswordFile() { return passwordFile; }
        public void setPasswordFile(String passwordFile) { this.passwordFile = passwordFile; }
        public String getToken() { return token; }
        public void setToken(String token) { this.token = token; }
        public String getTokenEnv() { return tokenEnv; }
        public void setTokenEnv(String tokenEnv) { this.tokenEnv = tokenEnv; }
        public String getTokenFile() { return tokenFile; }
        public void setTokenFile(String tokenFile) { this.tokenFile = tokenFile; }
    }

    /**
     * Cluster TLS. As with {@link SecurityConfig}, the two {@code *Password} fields only exist to
     * reject values written into the file; use the {@code *PasswordEnv} / {@code *PasswordFile} keys.
     */
    public static class TlsConfig {
        private boolean enabled = false;
        private String keystore = "";
        private String keystorePassword = "";
        private String keystorePasswordEnv = "";
        private String keystorePasswordFile = "";
        private String keystoreType = "JKS";
        private String truststore = "";
        private String truststorePassword = "";
        private String truststorePasswordEnv = "";
        private String truststorePasswordFile = "";
        private String truststoreType = "JKS";
        private String protocol = "TLSv1.3";
        private boolean mutualAuth = false;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getKeystore() { return keystore; }
        public void setKeystore(String keystore) { this.keystore = keystore; }
        public String getKeystorePassword() { return keystorePassword; }
        public void setKeystorePassword(String keystorePassword) { this.keystorePassword = keystorePassword; }
        public String getKeystorePasswordEnv() { return keystorePasswordEnv; }
        public void setKeystorePasswordEnv(String keystorePasswordEnv) { this.keystorePasswordEnv = keystorePasswordEnv; }
        public String getKeystorePasswordFile() { return keystorePasswordFile; }
        public void setKeystorePasswordFile(String keystorePasswordFile) { this.keystorePasswordFile = keystorePasswordFile; }
        public String getKeystoreType() { return keystoreType; }
        public void setKeystoreType(String keystoreType) { this.keystoreType = keystoreType; }
        public String getTruststore() { return truststore; }
        public void setTruststore(String truststore) { this.truststore = truststore; }
        public String getTruststorePassword() { return truststorePassword; }
        public void setTruststorePassword(String truststorePassword) { this.truststorePassword = truststorePassword; }
        public String getTruststorePasswordEnv() { return truststorePasswordEnv; }
        public void setTruststorePasswordEnv(String truststorePasswordEnv) { this.truststorePasswordEnv = truststorePasswordEnv; }
        public String getTruststorePasswordFile() { return truststorePasswordFile; }
        public void setTruststorePasswordFile(String truststorePasswordFile) { this.truststorePasswordFile = truststorePasswordFile; }
        public String getTruststoreType() { return truststoreType; }
        public void setTruststoreType(String truststoreType) { this.truststoreType = truststoreType; }
        public String getProtocol() { return protocol; }
        public void setProtocol(String protocol) { this.protocol = protocol; }
        public boolean isMutualAuth() { return mutualAuth; }
        public void setMutualAuth(boolean mutualAuth) { this.mutualAuth = mutualAuth; }
    }

    public static class SerializationConfig {
        private CompactConfig compact = new CompactConfig();

        public CompactConfig getCompact() { return compact; }
        public void setCompact(CompactConfig compact) { this.compact = compact; }
    }

    public static class CompactConfig {
        private List<String> classes = List.of();

        public List<String> getClasses() { return classes; }
        public void setClasses(List<String> classes) { this.classes = classes; }
    }

    public static class McpConfig {
        private ServerInfo server = new ServerInfo();
        private List<CustomPromptConfig> prompts = List.of();

        public ServerInfo getServer() { return server; }
        public void setServer(ServerInfo server) { this.server = server; }
        public List<CustomPromptConfig> getPrompts() { return prompts; }
        public void setPrompts(List<CustomPromptConfig> prompts) { this.prompts = prompts; }
    }

    public static class CustomPromptConfig {
        private String name = "";
        private String description = "";
        private String template = "";
        private List<PromptArgumentConfig> arguments = List.of();

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public String getDescription() { return description; }
        public void setDescription(String description) { this.description = description; }
        public String getTemplate() { return template; }
        public void setTemplate(String template) { this.template = template; }
        public List<PromptArgumentConfig> getArguments() { return arguments; }
        public void setArguments(List<PromptArgumentConfig> arguments) { this.arguments = arguments; }
    }

    public static class PromptArgumentConfig {
        private String name = "";
        private String description = "";
        private boolean required = false;
        private String defaultValue = "";

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public String getDescription() { return description; }
        public void setDescription(String description) { this.description = description; }
        public boolean isRequired() { return required; }
        public void setRequired(boolean required) { this.required = required; }
        public String getDefaultValue() { return defaultValue; }
        public void setDefaultValue(String defaultValue) { this.defaultValue = defaultValue; }
    }

    public static class ServerInfo {
        private String name = "hazelcast-mcp-server";
        private String version = "1.0.0";
        private String transport = "stdio";
        private HttpConfig http = new HttpConfig();

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public String getVersion() { return version; }
        public void setVersion(String version) { this.version = version; }
        public String getTransport() { return transport; }
        public void setTransport(String transport) { this.transport = transport; }
        public HttpConfig getHttp() { return http; }
        public void setHttp(HttpConfig http) { this.http = http; }
    }

    /**
     * HTTP listener for the Streamable HTTP / SSE transports. The endpoint has no authentication of
     * its own, so it binds to loopback unless told otherwise; restrict who can reach it on the network.
     */
    public static class HttpConfig {
        private int port = 8080;
        private String host = "127.0.0.1";
        private List<String> allowedOrigins = List.of();
        private List<String> allowedHosts = List.of();

        public int getPort() { return port; }
        public void setPort(int port) { this.port = port; }
        public String getHost() { return host; }
        public void setHost(String host) { this.host = host; }
        /** If non-empty (or allowedHosts is), requests with an Origin header are accepted only for these origins. */
        public List<String> getAllowedOrigins() { return allowedOrigins; }
        public void setAllowedOrigins(List<String> allowedOrigins) {
            this.allowedOrigins = allowedOrigins != null ? allowedOrigins : List.of();
        }
        /** If non-empty, the Host header must be one of these values (DNS-rebinding protection). */
        public List<String> getAllowedHosts() { return allowedHosts; }
        public void setAllowedHosts(List<String> allowedHosts) {
            this.allowedHosts = allowedHosts != null ? allowedHosts : List.of();
        }
    }

    public static class AccessConfig {
        private String mode = "all"; // "all", "allowlist", "denylist"
        private AllowlistConfig allowlist = new AllowlistConfig();
        private DenylistConfig denylist = new DenylistConfig();
        private OperationsConfig operations = new OperationsConfig();

        public String getMode() { return mode; }
        public void setMode(String mode) { this.mode = mode; }
        public AllowlistConfig getAllowlist() { return allowlist; }
        public void setAllowlist(AllowlistConfig allowlist) { this.allowlist = allowlist; }
        public DenylistConfig getDenylist() { return denylist; }
        public void setDenylist(DenylistConfig denylist) { this.denylist = denylist; }
        public OperationsConfig getOperations() { return operations; }
        public void setOperations(OperationsConfig operations) { this.operations = operations; }
    }

    public static class AllowlistConfig {
        private List<String> maps = List.of();
        private List<String> queues = List.of();
        private List<String> vectors = List.of();
        private List<String> lists = List.of();
        private List<String> sets = List.of();
        private List<String> multimaps = List.of();
        private List<String> topics = List.of();
        private List<String> ringbuffers = List.of();
        private List<String> atomics = List.of();

        public List<String> getMaps() { return maps; }
        public void setMaps(List<String> maps) { this.maps = maps; }
        public List<String> getQueues() { return queues; }
        public void setQueues(List<String> queues) { this.queues = queues; }
        public List<String> getVectors() { return vectors; }
        public void setVectors(List<String> vectors) { this.vectors = vectors; }
        public List<String> getLists() { return lists; }
        public void setLists(List<String> lists) { this.lists = lists; }
        public List<String> getSets() { return sets; }
        public void setSets(List<String> sets) { this.sets = sets; }
        public List<String> getMultimaps() { return multimaps; }
        public void setMultimaps(List<String> multimaps) { this.multimaps = multimaps; }
        public List<String> getTopics() { return topics; }
        public void setTopics(List<String> topics) { this.topics = topics; }
        public List<String> getRingbuffers() { return ringbuffers; }
        public void setRingbuffers(List<String> ringbuffers) { this.ringbuffers = ringbuffers; }
        public List<String> getAtomics() { return atomics; }
        public void setAtomics(List<String> atomics) { this.atomics = atomics; }
    }

    public static class DenylistConfig {
        private List<String> maps = List.of();
        private List<String> vectors = List.of();
        private List<String> queues = List.of();
        private List<String> lists = List.of();
        private List<String> sets = List.of();
        private List<String> multimaps = List.of();
        private List<String> topics = List.of();
        private List<String> ringbuffers = List.of();
        private List<String> atomics = List.of();

        public List<String> getMaps() { return maps; }
        public void setMaps(List<String> maps) { this.maps = maps; }
        public List<String> getVectors() { return vectors; }
        public void setVectors(List<String> vectors) { this.vectors = vectors; }
        public List<String> getQueues() { return queues; }
        public void setQueues(List<String> queues) { this.queues = queues; }
        public List<String> getLists() { return lists; }
        public void setLists(List<String> lists) { this.lists = lists; }
        public List<String> getSets() { return sets; }
        public void setSets(List<String> sets) { this.sets = sets; }
        public List<String> getMultimaps() { return multimaps; }
        public void setMultimaps(List<String> multimaps) { this.multimaps = multimaps; }
        public List<String> getTopics() { return topics; }
        public void setTopics(List<String> topics) { this.topics = topics; }
        public List<String> getRingbuffers() { return ringbuffers; }
        public void setRingbuffers(List<String> ringbuffers) { this.ringbuffers = ringbuffers; }
        public List<String> getAtomics() { return atomics; }
        public void setAtomics(List<String> atomics) { this.atomics = atomics; }
    }

    /**
     * Operation switches. The default is read-only: no writes, no clear, and SQL limited to SELECT.
     * {@code clear} only takes effect together with {@code write}.
     */
    public static class OperationsConfig {
        private boolean sql = true;
        private boolean write = false; // read-only unless a cluster's access block enables writes
        private boolean clear = false; // destructive ops disabled by default

        public boolean isSql() { return sql; }
        public void setSql(boolean sql) { this.sql = sql; }
        public boolean isWrite() { return write; }
        public void setWrite(boolean write) { this.write = write; }
        public boolean isClear() { return clear; }
        public void setClear(boolean clear) { this.clear = clear; }
    }

    // --- Top-level getters/setters ---

    public HazelcastConfig getHazelcast() { return hazelcast; }
    public void setHazelcast(HazelcastConfig hazelcast) { this.hazelcast = hazelcast; }
    public McpConfig getMcp() { return mcp; }
    public void setMcp(McpConfig mcp) { this.mcp = mcp; }
    public AccessConfig getAccess() { return access; }
    public void setAccess(AccessConfig access) { this.access = access; }

    // --- Loading ---

    /**
     * Load the configuration, apply environment overrides and validate it.
     *
     * @param configPath path of the YAML file, or {@code null} to look for {@code hazelcast-mcp.yaml}
     *                   in the working directory and then on the classpath
     * @throws ConfigurationException if the file is missing, unreadable or invalid
     */
    public static McpServerConfig load(String configPath) {
        return load(configPath, System::getenv);
    }

    /** As {@link #load(String)}, reading environment variables through {@code env} (for tests). */
    public static McpServerConfig load(String configPath, Function<String, String> env) {
        McpServerConfig config;
        if (configPath != null) {
            Path path = Path.of(configPath);
            if (!Files.isRegularFile(path)) {
                throw new ConfigurationException("Configuration file not found: " + path.toAbsolutePath());
            }
            config = parse(path);
        } else {
            Path path = Path.of(DEFAULT_CONFIG_FILE);
            if (Files.isRegularFile(path)) {
                config = parse(path);
            } else {
                config = parseClasspathDefault();
            }
        }
        config.env = env;
        config.applyEnvOverrides();
        config.resolveClusters(); // fail now, not on the first tool call
        return config;
    }

    private static McpServerConfig parse(Path path) {
        logger.info("Loading configuration from: {}", path.toAbsolutePath());
        try (InputStream in = Files.newInputStream(path)) {
            return new ObjectMapper(new YAMLFactory()).readValue(in, McpServerConfig.class);
        } catch (IOException e) {
            throw new ConfigurationException("Invalid configuration file " + path.toAbsolutePath()
                    + ": " + describe(e));
        }
    }

    private static McpServerConfig parseClasspathDefault() {
        try (InputStream in = McpServerConfig.class.getClassLoader().getResourceAsStream(DEFAULT_CONFIG_FILE)) {
            if (in == null) {
                logger.info("No configuration file found, using defaults");
                return new McpServerConfig();
            }
            logger.info("Loading configuration from classpath: {}", DEFAULT_CONFIG_FILE);
            return new ObjectMapper(new YAMLFactory()).readValue(in, McpServerConfig.class);
        } catch (IOException e) {
            throw new ConfigurationException("Invalid bundled configuration " + DEFAULT_CONFIG_FILE
                    + ": " + describe(e));
        }
    }

    /**
     * Describe a parse error without echoing file content: YAML syntax errors quote the offending
     * lines, which could contain a secret someone pasted into the file by mistake.
     */
    private static String describe(IOException e) {
        if (e instanceof JsonMappingException mapping) {
            String where = mapping.getPathReference();
            String what = mapping.getOriginalMessage();
            int newline = what != null ? what.indexOf('\n') : -1;
            if (newline > 0) {
                what = what.substring(0, newline);
            }
            return what + (where != null && !where.isEmpty() ? " (at " + where + ")" : "");
        }
        if (e instanceof JsonProcessingException parsing && parsing.getLocation() != null) {
            return "YAML syntax error at line " + parsing.getLocation().getLineNr()
                    + ", column " + parsing.getLocation().getColumnNr();
        }
        return e.getClass().getSimpleName();
    }

    private String env(String name) {
        String value = env.apply(name);
        return value == null || value.isEmpty() ? null : value;
    }

    private void applyEnvOverrides() {
        String transport = env(ENV_PREFIX + "TRANSPORT");
        if (transport != null) {
            mcp.getServer().setTransport(transport);
        }
        String httpHost = env(ENV_PREFIX + "HTTP_HOST");
        if (httpHost != null) {
            mcp.getServer().getHttp().setHost(httpHost);
        }
        String httpPort = env(ENV_PREFIX + "HTTP_PORT");
        if (httpPort != null) {
            try {
                mcp.getServer().getHttp().setPort(Integer.parseInt(httpPort.trim()));
            } catch (NumberFormatException e) {
                throw new ConfigurationException(ENV_PREFIX + "HTTP_PORT must be a number");
            }
        }
        String accessMode = env(ENV_PREFIX + "ACCESS_MODE");
        if (accessMode != null) {
            access.setMode(accessMode);
        }

        // The remaining overrides address "the" cluster and therefore only exist for the legacy form.
        String clusterName = env(ENV_PREFIX + "CLUSTER_NAME");
        String clusterMembers = env(ENV_PREFIX + "CLUSTER_MEMBERS");
        String username = env(ENV_PREFIX + "SECURITY_USERNAME");
        if (!hazelcast.getClusters().isEmpty()) {
            if (clusterName != null || clusterMembers != null || username != null) {
                logger.warn("{}CLUSTER_NAME / {}CLUSTER_MEMBERS / {}SECURITY_USERNAME are ignored because "
                        + "'hazelcast.clusters' is configured", ENV_PREFIX, ENV_PREFIX, ENV_PREFIX);
            }
            return;
        }
        if (clusterName != null) {
            hazelcast.getCluster().setName(clusterName);
        }
        if (clusterMembers != null) {
            hazelcast.getCluster().setMembers(List.of(clusterMembers.split(",")));
        }
        if (username != null) {
            hazelcast.getSecurity().setUsername(username);
        }
    }

    // --- Cluster resolution ---

    /**
     * Turn the raw configuration into validated, immutable cluster settings with secrets resolved.
     *
     * @throws ConfigurationException on any invalid or ambiguous setting
     */
    public List<ClusterSettings> resolveClusters() {
        List<ClusterSettings> result = new ArrayList<>();
        List<ClusterEntry> entries = hazelcast.getClusters();

        if (entries.isEmpty()) {
            ClusterConfig legacy = hazelcast.getCluster();
            result.add(resolveCluster("hazelcast", DEFAULT_CLUSTER_ID, legacy.getName(), legacy.getMembers(),
                    legacy.getEdition(), hazelcast.getSecurity(), hazelcast.getTls(), access, null, true));
            return List.copyOf(result);
        }

        if (hazelcast.isLegacyDeclared()) {
            throw new ConfigurationException("Both 'hazelcast.clusters' and the single-cluster keys "
                    + "('hazelcast.cluster', 'hazelcast.security', 'hazelcast.tls') are present. "
                    + "Use one form only.");
        }

        Set<String> seen = new HashSet<>();
        for (int i = 0; i < entries.size(); i++) {
            ClusterEntry entry = entries.get(i);
            String where = "hazelcast.clusters[" + i + "]";
            if (entry == null) {
                throw new ConfigurationException(where + " is empty");
            }
            String id = entry.getId() == null ? "" : entry.getId().trim();
            if (!CLUSTER_ID_PATTERN.matcher(id).matches()) {
                throw new ConfigurationException(where + ".id '" + id + "' is invalid. An id starts with a "
                        + "letter or digit and may contain letters, digits, '-' and '_' (max 63 characters).");
            }
            // '-' and '_' map to the same environment variable name, so treat them as the same id.
            if (!seen.add(envToken(id))) {
                throw new ConfigurationException(where + ".id '" + id + "' is not unique "
                        + "(ids are compared case-insensitively, '-' equals '_')");
            }
            result.add(resolveCluster(where, id, entry.getName(), entry.getMembers(), entry.getEdition(),
                    entry.getSecurity(), entry.getTls(),
                    entry.getAccess() != null ? entry.getAccess() : access,
                    entry.getConnection(), false));
        }
        return List.copyOf(result);
    }

    private ClusterSettings resolveCluster(String where, String id, String name, List<String> members,
                                           String edition, SecurityConfig security, TlsConfig tls,
                                           AccessConfig clusterAccess, ConnectionConfig connection,
                                           boolean legacy) {
        if (name == null || name.isBlank()) {
            throw new ConfigurationException(where + ": cluster name is missing");
        }
        List<String> addresses = new ArrayList<>();
        if (members != null) {
            for (String member : members) {
                if (member != null && !member.isBlank()) {
                    addresses.add(member.trim());
                }
            }
        }
        if (addresses.isEmpty()) {
            throw new ConfigurationException(where + ": at least one member address is required");
        }

        String mode = clusterAccess.getMode() == null ? "" : clusterAccess.getMode().toLowerCase(Locale.ROOT);
        if (!ACCESS_MODES.contains(mode)) {
            throw new ConfigurationException(where + ": access mode '" + clusterAccess.getMode()
                    + "' is invalid. Use 'all', 'allowlist' or 'denylist'.");
        }

        String envId = envToken(id);
        Secret password = resolveSecret(where + ".security", "password",
                security.getPassword(), security.getPasswordEnv(), security.getPasswordFile(),
                legacy ? List.of(ENV_PREFIX + "SECURITY_PASSWORD", clusterEnv(envId, "PASSWORD"))
                        : List.of(clusterEnv(envId, "PASSWORD")));
        Secret token = resolveSecret(where + ".security", "token",
                security.getToken(), security.getTokenEnv(), security.getTokenFile(),
                legacy ? List.of(ENV_PREFIX + "SECURITY_TOKEN", clusterEnv(envId, "TOKEN"))
                        : List.of(clusterEnv(envId, "TOKEN")));
        Secret keystorePassword = resolveSecret(where + ".tls", "keystorePassword",
                tls.getKeystorePassword(), tls.getKeystorePasswordEnv(), tls.getKeystorePasswordFile(),
                legacy ? List.of(ENV_PREFIX + "TLS_KEYSTORE_PASSWORD", clusterEnv(envId, "KEYSTORE_PASSWORD"))
                        : List.of(clusterEnv(envId, "KEYSTORE_PASSWORD")));
        Secret truststorePassword = resolveSecret(where + ".tls", "truststorePassword",
                tls.getTruststorePassword(), tls.getTruststorePasswordEnv(), tls.getTruststorePasswordFile(),
                legacy ? List.of(ENV_PREFIX + "TLS_TRUSTSTORE_PASSWORD", clusterEnv(envId, "TRUSTSTORE_PASSWORD"))
                        : List.of(clusterEnv(envId, "TRUSTSTORE_PASSWORD")));

        String username = security.getUsername() == null ? "" : security.getUsername().trim();
        if (!username.isEmpty() && token.isPresent()) {
            throw new ConfigurationException(where + ".security: both a username and a token are "
                    + "configured. Use one authentication method.");
        }
        if (!username.isEmpty() && !password.isPresent()) {
            throw new ConfigurationException(where + ".security: username '" + username + "' is set but no "
                    + "password was provided. Set the environment variable " + clusterEnv(envId, "PASSWORD")
                    + ", or reference one with 'passwordEnv' / 'passwordFile'.");
        }

        TlsSettings tlsSettings = new TlsSettings(tls.isEnabled(),
                nullToEmpty(tls.getKeystore()), keystorePassword, nullToEmpty(tls.getKeystoreType()),
                nullToEmpty(tls.getTruststore()), truststorePassword, nullToEmpty(tls.getTruststoreType()),
                nullToEmpty(tls.getProtocol()), tls.isMutualAuth());

        int connectTimeout = firstNonNull(
                connection != null ? connection.getConnectTimeoutSeconds() : null,
                hazelcast.getConnection().getConnectTimeoutSeconds(), DEFAULT_CONNECT_TIMEOUT_SECONDS);
        int retryInterval = firstNonNull(
                connection != null ? connection.getRetryIntervalSeconds() : null,
                hazelcast.getConnection().getRetryIntervalSeconds(), DEFAULT_RETRY_INTERVAL_SECONDS);
        if (connectTimeout < 1 || connectTimeout > 600) {
            throw new ConfigurationException(where + ": connectTimeoutSeconds must be between 1 and 600");
        }
        if (retryInterval < 1 || retryInterval > 3600) {
            throw new ConfigurationException(where + ": retryIntervalSeconds must be between 1 and 3600");
        }

        return new ClusterSettings(id, name.trim(), addresses, Edition.parse(edition, where),
                username, password, token, tlsSettings, clusterAccess,
                Duration.ofSeconds(connectTimeout), Duration.ofSeconds(retryInterval));
    }

    /**
     * Resolve one secret. Order: explicit {@code <key>Env}, explicit {@code <key>File}, then the
     * conventional environment variable names. A value written into the YAML file is an error.
     */
    private Secret resolveSecret(String where, String key, String inline, String envName, String file,
                                 List<String> conventionalEnvNames) {
        if (inline != null && !inline.isEmpty()) {
            throw new ConfigurationException(where + "." + key + " must not be written into the "
                    + "configuration file. Provide it through an environment variable ("
                    + conventionalEnvNames.get(conventionalEnvNames.size() - 1) + ", or '" + key
                    + "Env: <VARIABLE>') or a mounted secret file ('" + key + "File: <path>').");
        }
        boolean hasEnv = envName != null && !envName.isBlank();
        boolean hasFile = file != null && !file.isBlank();
        if (hasEnv && hasFile) {
            throw new ConfigurationException(where + ": set either " + key + "Env or " + key + "File, not both");
        }
        if (hasEnv) {
            String value = env(envName.trim());
            if (value == null) {
                throw new ConfigurationException(where + "." + key + "Env refers to environment variable '"
                        + envName.trim() + "', which is not set");
            }
            return Secret.of(value);
        }
        if (hasFile) {
            try {
                return Secret.of(stripLineEnd(Files.readString(Path.of(file.trim()))));
            } catch (IOException | RuntimeException e) {
                throw new ConfigurationException(where + "." + key + "File '" + file.trim()
                        + "' cannot be read (" + e.getClass().getSimpleName() + ")");
            }
        }
        for (String name : conventionalEnvNames) {
            String value = env(name);
            if (value != null) {
                return Secret.of(value);
            }
        }
        return Secret.none();
    }

    /** Conventional per-cluster variable name, e.g. HAZELCAST_MCP_CLUSTER_CORE_PROD_PASSWORD. */
    public static String clusterEnv(String envId, String suffix) {
        return ENV_PREFIX + "CLUSTER_" + envId + "_" + suffix;
    }

    /** Cluster id as it appears inside environment variable names: upper case, '-' becomes '_'. */
    public static String envToken(String id) {
        return id.toUpperCase(Locale.ROOT).replace('-', '_');
    }

    private static String stripLineEnd(String value) {
        int end = value.length();
        while (end > 0 && (value.charAt(end - 1) == '\n' || value.charAt(end - 1) == '\r')) {
            end--;
        }
        return value.substring(0, end);
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    private static int firstNonNull(Integer first, Integer second, int fallback) {
        if (first != null) {
            return first;
        }
        return second != null ? second : fallback;
    }
}
