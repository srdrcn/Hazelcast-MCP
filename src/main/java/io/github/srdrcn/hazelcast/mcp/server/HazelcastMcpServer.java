package io.github.srdrcn.hazelcast.mcp.server;

import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnection;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.prompts.BuiltInPrompts;
import io.github.srdrcn.hazelcast.mcp.resources.ClusterResources;
import io.github.srdrcn.hazelcast.mcp.tools.ClusterInfoTools;
import io.github.srdrcn.hazelcast.mcp.tools.ClusterToolRouter;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.json.jackson2.JacksonMcpJsonMapper;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.server.transport.DefaultServerTransportSecurityValidator;
import io.modelcontextprotocol.server.transport.ServerTransportSecurityValidator;
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider;
import io.modelcontextprotocol.server.transport.HttpServletSseServerTransportProvider;
import io.modelcontextprotocol.server.transport.HttpServletStreamableServerTransportProvider;
import io.modelcontextprotocol.spec.McpSchema.ServerCapabilities;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import jakarta.servlet.Servlet;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Main entry point for the Hazelcast MCP Server.
 * Supports stdio (default), Streamable HTTP, and legacy SSE transports.
 *
 * <ul>
 *   <li>stdio — Standard MCP stdio transport for local AI client integration</li>
 *   <li>http / sse — Streamable HTTP transport for network-accessible MCP (protocol 2025-06-18)</li>
 *   <li>sse-legacy — Legacy SSE transport (protocol 2024-11-05 only)</li>
 * </ul>
 *
 * <p>The server starts whether or not the configured clusters are reachable. Only an invalid
 * configuration or a transport that cannot start (for example a port that is already in use)
 * prevents startup.
 */
public class HazelcastMcpServer {

    private static final Logger logger = LoggerFactory.getLogger(HazelcastMcpServer.class);

    private McpSyncServer mcpServer;
    private ClusterRegistry registry;
    private McpServerConfig config;
    private Server jettyServer; // only used for HTTP transports
    private ServerConnector httpConnector;
    private boolean stopped;

    public static void main(String[] args) throws Exception {
        String configPath = args.length > 0 ? args[0] : null;
        HazelcastMcpServer server = new HazelcastMcpServer();
        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "hazelcast-mcp-shutdown"));
        try {
            server.start(McpServerConfig.load(configPath));
        } catch (Exception e) {
            // Nothing useful can run. Release what was started and end with a non-zero status by
            // letting the exception leave main(); no System.exit, so embedding code is not killed.
            logger.error("Hazelcast MCP Server could not start: {}", e.getMessage());
            server.stop();
            throw e;
        }
        server.awaitTermination();
    }

    /**
     * Start the server. Returns once the transport is up; it does not wait for the clusters beyond
     * one bounded, parallel connection attempt.
     */
    public void start(McpServerConfig config) throws Exception {
        this.config = config;
        logger.info("Hazelcast MCP Server v{} starting...", config.getMcp().getServer().getVersion());

        // 1. Clusters: connect lazily and independently; an unreachable cluster is not fatal.
        List<ClusterSettings> clusters = config.resolveClusters();
        registry = new ClusterRegistry(clusters);
        Duration warmUp = clusters.stream().map(ClusterSettings::connectTimeout)
                .max(Duration::compareTo).orElse(Duration.ofSeconds(10)).plusSeconds(2);
        registry.connectAll(warmUp);
        registry.startBackgroundRetry();

        // 2. Tools: list_clusters, plus every data-structure tool once, routed by its 'cluster'
        //    argument. Tools that no configured cluster can support are not registered.
        List<McpServerFeatures.SyncToolSpecification> allTools = new ArrayList<>();
        allTools.addAll(new ClusterInfoTools(registry).getToolSpecifications());
        allTools.addAll(new ClusterToolRouter(registry).getToolSpecifications());

        ClusterResources clusterResources = new ClusterResources(registry);
        List<McpServerFeatures.SyncResourceSpecification> allResources =
                new ArrayList<>(clusterResources.getResourceSpecifications());
        List<McpServerFeatures.SyncResourceTemplateSpecification> allResourceTemplates =
                new ArrayList<>(clusterResources.getResourceTemplateSpecifications());

        BuiltInPrompts builtInPrompts = new BuiltInPrompts(config.getMcp().getPrompts());
        List<McpServerFeatures.SyncPromptSpecification> allPrompts =
                new ArrayList<>(builtInPrompts.getPromptSpecifications());

        // 3. Transport
        String transport = config.getMcp().getServer().getTransport();
        if ("sse".equalsIgnoreCase(transport) || "http".equalsIgnoreCase(transport)) {
            startStreamableHttpTransport(allTools, allResources, allResourceTemplates, allPrompts);
        } else if ("sse-legacy".equalsIgnoreCase(transport)) {
            startSseTransport(allTools, allResources, allResourceTemplates, allPrompts);
        } else {
            startStdioTransport(allTools, allResources, allResourceTemplates, allPrompts);
        }

        logger.info("Hazelcast MCP Server started successfully");
        logger.info("  Transport: {}", transport);
        if ("sse".equalsIgnoreCase(transport) || "http".equalsIgnoreCase(transport)) {
            logger.info("  Streamable HTTP endpoint: http://{}:{}/mcp", boundHost(), httpPort());
        } else if ("sse-legacy".equalsIgnoreCase(transport)) {
            logger.info("  SSE endpoint: http://{}:{}/sse", boundHost(), httpPort());
        }
        logger.info("  Tools registered: {}", allTools.size());
        logger.info("  Resources registered: {} (+ {} templates)", allResources.size(), allResourceTemplates.size());
        logger.info("  Prompts registered: {}", allPrompts.size());
        for (ClusterConnection connection : registry.all()) {
            logger.info("  Cluster '{}' ({}): {}{}", connection.id(), connection.settings().clusterName(),
                    connection.state(),
                    connection.isConnected() ? ", " + connection.memberCount() + " member(s)" : "");
        }
    }

    /** Block while an HTTP transport is serving. Returns immediately for stdio. */
    public void awaitTermination() throws InterruptedException {
        Server server = jettyServer;
        if (server != null) {
            server.join();
        }
    }

    /** The cluster registry of the running server (for tests and embedding). */
    public ClusterRegistry registry() {
        return registry;
    }

    private void startStdioTransport(
            List<McpServerFeatures.SyncToolSpecification> tools,
            List<McpServerFeatures.SyncResourceSpecification> resources,
            List<McpServerFeatures.SyncResourceTemplateSpecification> resourceTemplates,
            List<McpServerFeatures.SyncPromptSpecification> prompts) {

        StdioServerTransportProvider transportProvider = new StdioServerTransportProvider(new JacksonMcpJsonMapper(new ObjectMapper()));

        mcpServer = McpServer.sync(transportProvider)
                .serverInfo(config.getMcp().getServer().getName(),
                        config.getMcp().getServer().getVersion())
                .capabilities(ServerCapabilities.builder()
                        .resources(false, true)
                        .tools(true)
                        .prompts(true)
                        .logging()
                        .build())
                .tools(tools)
                .resources(resources)
                .resourceTemplates(resourceTemplates)
                .prompts(prompts)
                .build();
    }

    /**
     * Start Streamable HTTP transport (MCP protocol 2025-06-18).
     * This is the recommended transport for network-accessible MCP servers.
     */
    private void startStreamableHttpTransport(
            List<McpServerFeatures.SyncToolSpecification> tools,
            List<McpServerFeatures.SyncResourceSpecification> resources,
            List<McpServerFeatures.SyncResourceTemplateSpecification> resourceTemplates,
            List<McpServerFeatures.SyncPromptSpecification> prompts) throws Exception {

        // Create Streamable HTTP transport provider (supports protocol 2025-06-18)
        HttpServletStreamableServerTransportProvider streamableTransport =
                HttpServletStreamableServerTransportProvider.builder()
                        .jsonMapper(new JacksonMcpJsonMapper(new ObjectMapper()))
                        .mcpEndpoint("/mcp")
                        .securityValidator(securityValidator())
                        .build();

        // Build MCP server with Streamable HTTP transport
        mcpServer = McpServer.sync(streamableTransport)
                .serverInfo(config.getMcp().getServer().getName(),
                        config.getMcp().getServer().getVersion())
                .capabilities(ServerCapabilities.builder()
                        .resources(false, true)
                        .tools(true)
                        .prompts(true)
                        .logging()
                        .build())
                .tools(tools)
                .resources(resources)
                .resourceTemplates(resourceTemplates)
                .prompts(prompts)
                .build();

        startJetty("mcp-streamable", streamableTransport);
        logger.info("Jetty Streamable HTTP server listening on {}:{}", boundHost(), httpPort());
    }

    /**
     * Start legacy SSE transport (MCP protocol 2024-11-05 only).
     * Use transport: "sse-legacy" in config to use this transport.
     */
    private void startSseTransport(
            List<McpServerFeatures.SyncToolSpecification> tools,
            List<McpServerFeatures.SyncResourceSpecification> resources,
            List<McpServerFeatures.SyncResourceTemplateSpecification> resourceTemplates,
            List<McpServerFeatures.SyncPromptSpecification> prompts) throws Exception {

        // Create SSE transport provider (protocol 2024-11-05 only)
        HttpServletSseServerTransportProvider sseTransport =
                HttpServletSseServerTransportProvider.builder()
                        .jsonMapper(new JacksonMcpJsonMapper(new ObjectMapper()))
                        .messageEndpoint("/mcp/message")
                        .securityValidator(securityValidator())
                        .build();

        // Build MCP server with SSE transport
        mcpServer = McpServer.sync(sseTransport)
                .serverInfo(config.getMcp().getServer().getName(),
                        config.getMcp().getServer().getVersion())
                .capabilities(ServerCapabilities.builder()
                        .resources(false, true)
                        .tools(true)
                        .prompts(true)
                        .logging()
                        .build())
                .tools(tools)
                .resources(resources)
                .resourceTemplates(resourceTemplates)
                .prompts(prompts)
                .build();

        startJetty("mcp-sse", sseTransport);
        logger.info("Jetty SSE server listening on {}:{}", boundHost(), httpPort());
    }

    /**
     * Start embedded Jetty 12 on the configured host and port (not on all interfaces unless the
     * configuration says so).
     */
    private void startJetty(String servletName, Servlet servlet) throws Exception {
        McpServerConfig.HttpConfig http = config.getMcp().getServer().getHttp();
        String host = boundHost();

        Server server = new Server();
        HttpConfiguration httpConfiguration = new HttpConfiguration();
        httpConfiguration.setSendServerVersion(false);
        ServerConnector connector = new ServerConnector(server, new HttpConnectionFactory(httpConfiguration));
        connector.setHost(host);
        connector.setPort(http.getPort());
        server.addConnector(connector);

        ServletContextHandler context = new ServletContextHandler();
        context.setContextPath("/");
        context.addServlet(new ServletHolder(servletName, servlet), "/*");
        server.setHandler(context);

        jettyServer = server;
        httpConnector = connector;
        server.start();

        if (!isLoopback(host)) {
            logger.warn("The MCP HTTP endpoint has no authentication of its own and is bound to {}. "
                    + "Make sure only trusted clients can reach it (for example with a NetworkPolicy).", host);
        }
    }

    private String boundHost() {
        String host = config.getMcp().getServer().getHttp().getHost();
        return host == null || host.isBlank() ? "127.0.0.1" : host.trim();
    }

    private static boolean isLoopback(String host) {
        return host.equals("localhost") || host.startsWith("127.") || host.equals("::1") || host.equals("[::1]");
    }

    /** Origin/Host header validation if configured; otherwise requests are not restricted by header. */
    private ServerTransportSecurityValidator securityValidator() {
        McpServerConfig.HttpConfig http = config.getMcp().getServer().getHttp();
        if (http.getAllowedOrigins().isEmpty() && http.getAllowedHosts().isEmpty()) {
            return ServerTransportSecurityValidator.NOOP;
        }
        return DefaultServerTransportSecurityValidator.builder()
                .allowedOrigins(http.getAllowedOrigins())
                .allowedHosts(http.getAllowedHosts())
                .build();
    }

    /** The port the HTTP transport actually listens on (useful with port 0), or -1 for stdio. */
    public int httpPort() {
        ServerConnector connector = httpConnector;
        return connector != null ? connector.getLocalPort() : -1;
    }

    public synchronized void stop() {
        if (stopped) {
            return;
        }
        stopped = true;
        logger.info("Shutting down Hazelcast MCP Server...");
        try {
            if (jettyServer != null) {
                jettyServer.stop();
            }
            if (mcpServer != null) {
                mcpServer.close();
            }
            if (registry != null) {
                registry.close();
            }
            logger.info("Hazelcast MCP Server stopped.");
        } catch (Exception e) {
            logger.error("Error during shutdown: {}", e.getMessage(), e);
        }
    }
}
