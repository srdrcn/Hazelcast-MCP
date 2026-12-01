# =============================================================================
# Hazelcast MCP Server — multi-stage container build
# =============================================================================
# Build:  docker build -t hazelcast-mcp-server .
# Run:    docker run -i hazelcast-mcp-server                               (stdio)
#         docker run -p 3000:3000 -e HAZELCAST_MCP_TRANSPORT=http hazelcast-mcp-server
# Config: mount your own file and point HAZELCAST_MCP_CONFIG at it, e.g.
#         docker run -v $PWD/hazelcast-mcp.yaml:/config/hazelcast-mcp.yaml:ro \
#                    -e HAZELCAST_MCP_CONFIG=/config/hazelcast-mcp.yaml ...
#
# The image runs as a non-root user, needs no writable file system and works
# with an arbitrary user id (OpenShift restricted SCC).
# =============================================================================

# --- Stage 1: Build ---
FROM maven:3.9-eclipse-temurin-17 AS builder
WORKDIR /build

# Cache Maven dependencies first (layer caching optimization)
COPY pom.xml .
RUN mvn dependency:go-offline -B -q 2>/dev/null || true

# Copy source and build fat JAR (tests run in CI, not in the image build)
COPY src src
RUN mvn clean package -DskipTests -B -q

# --- Stage 2: Runtime ---
FROM eclipse-temurin:17-jre-alpine
LABEL org.opencontainers.image.title="Hazelcast MCP Server (multi-cluster fork)"
LABEL org.opencontainers.image.description="MCP server giving AI agents access to Hazelcast clusters. Fork of bhmortim/Hazelcast-MCP; not an official Hazelcast product."
LABEL org.opencontainers.image.source="https://github.com/srdrcn/Hazelcast-MCP"
LABEL org.opencontainers.image.licenses="Apache-2.0"

WORKDIR /app

# Fat JAR and the default configuration, readable by any user id in the root group
COPY --from=builder /build/target/hazelcast-mcp-server-*-SNAPSHOT.jar /app/hazelcast-mcp-server.jar
COPY docker/hazelcast-mcp-docker.yaml /app/hazelcast-mcp.yaml
COPY LICENSE NOTICE /app/
RUN chgrp -R 0 /app && chmod -R g=u /app

# HTTP port of the bundled configuration (3000) and of the OpenShift example (8080)
EXPOSE 3000 8080

ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError" \
    HAZELCAST_MCP_CONFIG="/app/hazelcast-mcp.yaml"

# Any non-root uid works; OpenShift replaces it with an arbitrary one from the project's range
USER 1001

# Console-only logging: nothing is written into the container file system
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -Dlogback.configurationFile=logback-console.xml -jar /app/hazelcast-mcp-server.jar \"$HAZELCAST_MCP_CONFIG\""]
