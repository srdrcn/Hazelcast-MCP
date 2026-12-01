package io.github.srdrcn.hazelcast.mcp.integration;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import io.github.srdrcn.hazelcast.mcp.access.AccessController;
import io.github.srdrcn.hazelcast.mcp.config.McpServerConfig;
import io.github.srdrcn.hazelcast.mcp.tools.AtomicTools;
import io.github.srdrcn.hazelcast.mcp.tools.CollectionTools;
import io.github.srdrcn.hazelcast.mcp.tools.MapTools;
import io.github.srdrcn.hazelcast.mcp.tools.MultiMapTools;
import io.github.srdrcn.hazelcast.mcp.tools.QueueTools;
import io.github.srdrcn.hazelcast.mcp.tools.RingbufferTools;
import io.github.srdrcn.hazelcast.mcp.tools.SqlTools;
import io.github.srdrcn.hazelcast.mcp.tools.TopicTools;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFeatures;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.assertError;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.assertOk;
import static io.github.srdrcn.hazelcast.mcp.integration.IntegrationTestSupport.call;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Client/member compatibility check: one representative round trip per tool family, executed with
 * the client jar from pom.xml against the member version chosen by the subclass.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class AbstractToolFamiliesIntegrationTest {

    private HazelcastInstance client;
    private final List<McpServerFeatures.SyncToolSpecification> tools = new ArrayList<>();

    /** The member under test. */
    protected abstract HazelcastTestContainer cluster();

    /** Major.minor the member is expected to report, e.g. "5.3". */
    protected abstract String expectedMajorMinor();

    @BeforeAll
    void setUp() {
        client = cluster().createClient();
        McpServerConfig.AccessConfig access = new McpServerConfig.AccessConfig();
        access.getOperations().setWrite(true);
        access.getOperations().setSql(true);
        AccessController ac = new AccessController(access);
        tools.addAll(new MapTools(client, ac).getToolSpecifications());
        tools.addAll(new SqlTools(client, ac).getToolSpecifications());
        tools.addAll(new QueueTools(client, ac).getToolSpecifications());
        tools.addAll(new CollectionTools(client, ac).getToolSpecifications());
        tools.addAll(new MultiMapTools(client, ac).getToolSpecifications());
        tools.addAll(new TopicTools(client, ac).getToolSpecifications());
        tools.addAll(new RingbufferTools(client, ac).getToolSpecifications());
        tools.addAll(new AtomicTools(client, ac).getToolSpecifications());
    }

    @AfterAll
    void tearDown() {
        if (client != null) {
            client.shutdown();
        }
    }

    @Test
    void memberVersionIsReadableFromTheClient() {
        Member member = client.getCluster().getMembers().iterator().next();
        String version = member.getVersion().toString();
        assertTrue(version.startsWith(expectedMajorMinor() + "."),
                "Expected a " + expectedMajorMinor() + ".x member but got " + version);
    }

    @Test
    void queueRoundTrip() {
        assertOk(call(tools, "queue_offer", Map.of("queueName", "compat-queue", "value", Map.of("job", 1))));
        assertTrue(assertOk(call(tools, "queue_size", Map.of("queueName", "compat-queue"))).contains("1"));
        assertTrue(assertOk(call(tools, "queue_poll", Map.of("queueName", "compat-queue"))).contains("job"));
    }

    @Test
    void listRoundTrip() {
        assertOk(call(tools, "list_add", Map.of("listName", "compat-list", "value", "first")));
        assertTrue(assertOk(call(tools, "list_get", Map.of("listName", "compat-list", "index", 0))).contains("first"));
    }

    @Test
    void setRoundTrip() {
        assertOk(call(tools, "set_add", Map.of("setName", "compat-set", "value", "member-a")));
        String present = assertOk(call(tools, "set_contains", Map.of("setName", "compat-set", "value", "member-a")));
        assertTrue(present.contains("EXISTS") && !present.contains("DOES NOT EXIST"), present);
        String absent = assertOk(call(tools, "set_contains", Map.of("setName", "compat-set", "value", "member-b")));
        assertTrue(absent.contains("DOES NOT EXIST"), absent);
    }

    @Test
    void multiMapRoundTrip() {
        assertOk(call(tools, "multimap_put", Map.of("multiMapName", "compat-mm", "key", "k", "value", "v1")));
        assertOk(call(tools, "multimap_put", Map.of("multiMapName", "compat-mm", "key", "k", "value", "v2")));
        String values = assertOk(call(tools, "multimap_get", Map.of("multiMapName", "compat-mm", "key", "k")));
        assertTrue(values.contains("v1") && values.contains("v2"), values);
    }

    @Test
    void topicPublish() {
        assertOk(call(tools, "topic_publish", Map.of("topicName", "compat-topic", "message", Map.of("hello", "world"))));
    }

    @Test
    void ringbufferRoundTrip() {
        String added = assertOk(call(tools, "ringbuffer_add", Map.of("ringbufferName", "compat-rb", "value", "event-1")));
        assertTrue(added.contains("\"sequence\":0"), added);
        assertTrue(assertOk(call(tools, "ringbuffer_read", Map.of("ringbufferName", "compat-rb", "sequence", 0)))
                .contains("event-1"));
    }

    @Test
    void sqlMappingAndQuery() {
        assertOk(call(tools, "map_put", Map.of("mapName", "compat_sql", "key", "k1", "value", Map.of("amount", 42))));
        assertOk(call(tools, "sql_create_mapping", Map.of(
                "mappingName", "compat_sql", "mapName", "compat_sql", "keyFormat", "varchar", "valueFormat", "json")));
        assertTrue(assertOk(call(tools, "sql_show_mappings", Map.of())).contains("compat_sql"));

        String rows = assertOk(call(tools, "sql_execute", Map.of(
                "query", "SELECT __key, this FROM compat_sql WHERE __key = ?", "params", List.of("k1"))));
        assertTrue(rows.contains("\"rowCount\":1"), rows);
        assertTrue(rows.contains("42"), rows);

        assertOk(call(tools, "sql_drop_mapping", Map.of("mappingName", "compat_sql")));
        assertFalse(assertOk(call(tools, "sql_show_mappings", Map.of())).contains("compat_sql"));
    }

    @Test
    void listStructuresSeesCreatedObjects() {
        assertOk(call(tools, "map_put", Map.of("mapName", "compat-structures", "key", "k", "value", 1)));
        String listing = assertOk(call(tools, "list_structures", Map.of("type", "IMap")));
        assertTrue(listing.contains("compat-structures"), listing);
    }

    /**
     * Documents a property of the client jar, not of the member: the Community client (5.5+) has no
     * CP Subsystem support and rejects AtomicLong on the client side, whatever the member version.
     * With an Enterprise client jar on the classpath this test is expected to need updating.
     */
    @Test
    void atomicLongIsRejectedByTheCommunityClient() {
        Assumptions.assumeFalse(ClientFeatures.detect().cpSubsystem(), "only meaningful with the Community client");
        String error = assertError(call(tools, "atomic_get", Map.of("name", "compat-counter")));
        assertTrue(error.contains("Enterprise"), error);
        assertEquals(1, client.getCluster().getMembers().size());
    }
}
