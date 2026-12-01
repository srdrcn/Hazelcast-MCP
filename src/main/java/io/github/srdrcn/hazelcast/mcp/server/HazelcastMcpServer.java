package io.github.srdrcn.hazelcast.mcp.server;

import io.github.srdrcn.hazelcast.mcp.access.AccessController;
import io.github.srdrcn.hazelcast.mcp.config.ClusterSettings;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnection;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;
import io.github.srdrcn.hazelcast.mcp.prompts.BuiltInPrompts;
import io.github.srdrcn.hazelcast.mcp.resources.ClusterResources;
import io.github.srdrcn.hazelcast.mcp.tools.MapTools;
import io.github.srdrcn.hazelcast.mcp.tools.SqlTools;
import io.github.srdrcn.hazelcast.mcp.tools.VectorTools;
import io.github.srdrcn.hazelcast.mcp.tools.QueueTools;
import io.github.srdrcn.hazelcast.mcp.tools.CollectionTools;
import io.github.srdrcn.hazelcast.mcp.tools.MultiMapTools;
import io.github.srdrcn.hazelcast.mcp.tools.AtomicTools;
import io.github.srdrcn.hazelcast.mcp.tools.TopicTools;
import io.github.srdrcn.hazelcast.mcp.tools.RingbufferTools;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.json.jackson2.JacksonMcpJsonMapper;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider;
import io.modelcontextprotocol.server.transport.HttpServletSseServerTransportProvider;
import io.modelcontextprotocol.server.transport.HttpServletStreamableServerTransportProvider;
import io.modelcontextprotocol.spec.McpSchema.ServerCapabilities;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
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

        // 2. Tool/resource/prompt providers.
        //    Interim wiring: everything targets the first configured cluster.
        ClusterConnection primary = registry.all().iterator().next();
        if (registry.size() > 1) {
            logger.warn("{} clusters are configured but tools are bound to '{}' only", registry.size(), primary.id());
        }
        AccessController accessController = primary.accessController();
        MapTools mapTools = new MapTools(primary::getClient, accessController);
        SqlTools sqlTools = new SqlTools(primary::getClient, accessController);
        VectorTools vectorTools = new VectorTools(primary::getClient, accessController);
        QueueTools queueTools = new QueueTools(primary::getClient, accessController);
        CollectionTools collectionTools = new CollectionTools(primary::getClient, accessController);
        MultiMapTools multiMapTools = new MultiMapTools(primary::getClient, accessController);
        AtomicTools atomicTools = new AtomicTools(primary::getClient, accessController);
        TopicTools topicTools = new TopicTools(primary::getClient, accessController);
        RingbufferTools ringbufferTools = new RingbufferTools(primary::getClient, accessController);
        ClusterResources clusterResources = new ClusterResources(primary);
        BuiltInPrompts builtInPrompts = new BuiltInPrompts(config.getMcp().getPrompts());

        List<McpServerFeatures.SyncToolSpecification> allTools = new ArrayList<>();
        allTools.addAll(mapTools.getToolSpecifications());
        allTools.addAll(sqlTools.getToolSpecifications());
        allTools.addAll(vectorTools.getToolSpecifications());
        allTools.addAll(queueTools.getToolSpecifications());
        allTools.addAll(collectionTools.getToolSpecifications());
        allTools.addAll(multiMapTools.getToolSpecifications());
        allTools.addAll(atomicTools.getToolSpecifications());
        allTools.addAll(topicTools.getToolSpecifications());
        allTools.addAll(ringbufferTools.getToolSpecifications());

        List<McpServerFeatures.SyncResourceSpecification> allResources = new ArrayList<>();
        allResources.addAll(clusterResources.getResourceSpecifications());

        List<McpServerFeatures.SyncPromptSpecification> allPrompts = new ArrayList<>();
        allPrompts.addAll(builtInPrompts.getPromptSpecifications());

        // 3. Transport
        String transport = config.getMcp().getServer().getTransport();
        if ("sse".equalsIgnoreCase(transport) || "http".equalsIgnoreCase(transport)) {
            startStreamableHttpTransport(allTools, allResources, allPrompts);
        } else if ("sse-legacy".equalsIgnoreCase(transport)) {
            startSseTransport(allTools, allResources, allPrompts);
        } else {
            startStdioTransport(allTools, allResources, allPrompts);
        }

        logger.info("Hazelcast MCP Server started successfully");
        logger.info("  Transport: {}", transport);
        if ("sse".equalsIgnoreCase(transport) || "http".equalsIgnoreCase(transport)) {
            logger.info("  Streamable HTTP endpoint: http://{}:{}/mcp",
                    config.getMcp().getServer().getHttp().getHost(),
                    config.getMcp().getServer().getHttp().getPort());
        } else if ("sse-legacy".equalsIgnoreCase(transport)) {
            logger.info("  SSE endpoint: http://{}:{}/sse",
                    config.getMcp().getServer().getHttp().getHost(),
                    config.getMcp().getServer().getHttp().getPort());
        }
        logger.info("  Tools registered: {}", allTools.size());
        logger.info("  Resources registered: {}", allResources.size());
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
            List<McpServerFeatures.SyncPromptSpecification> prompts) throws Exception {

        int port = config.getMcp().getServer().getHttp().getPort();
        String host = config.getMcp().getServer().getHttp().getHost();

        // Create Streamable HTTP transport provider (supports protocol 2025-06-18)
        HttpServletStreamableServerTransportProvider streamableTransport =
                HttpServletStreamableServerTransportProvider.builder()
                        .jsonMapper(new JacksonMcpJsonMapper(new ObjectMapper()))
                        .mcpEndpoint("/mcp")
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
                .prompts(prompts)
                .build();

        // Set up embedded Jetty 12 server
        jettyServer = new Server(port);

        ServletContextHandler context = new ServletContextHandler();
        context.setContextPath("/");
        context.addServlet(new ServletHolder("mcp-streamable", streamableTransport), "/*");
        jettyServer.setHandler(context);

        jettyServer.start();
        logger.info("Jetty Streamable HTTP server listening on {}:{}", host, port);
    }

    /**
     * Start legacy SSE transport (MCP protocol 2024-11-05 only).
     * Use transport: "sse-legacy" in config to use this transport.
     */
    private void startSseTransport(
            List<McpServerFeatures.SyncToolSpecification> tools,
            List<McpServerFeatures.SyncResourceSpecification> resources,
            List<McpServerFeatures.SyncPromptSpecification> prompts) throws Exception {

        int port = config.getMcp().getServer().getHttp().getPort();
        String host = config.getMcp().getServer().getHttp().getHost();

        // Create SSE transport provider (protocol 2024-11-05 only)
        HttpServletSseServerTransportProvider sseTransport =
                HttpServletSseServerTransportProvider.builder()
                        .jsonMapper(new JacksonMcpJsonMapper(new ObjectMapper()))
                        .messageEndpoint("/mcp/message")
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
                .prompts(prompts)
                .build();

        // Set up embedded Jetty 12 server
        jettyServer = new Server(port);

        ServletContextHandler context = new ServletContextHandler();
        context.setContextPath("/");
        context.addServlet(new ServletHolder("mcp-sse", sseTransport), "/*");
        jettyServer.setHandler(context);

        jettyServer.start();
        logger.info("Jetty SSE server listening on {}:{}", host, port);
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
