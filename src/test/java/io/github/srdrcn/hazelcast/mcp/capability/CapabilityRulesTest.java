package io.github.srdrcn.hazelcast.mcp.capability;

import com.hazelcast.version.MemberVersion;
import io.github.srdrcn.hazelcast.mcp.config.Edition;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFeatures;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import static io.github.srdrcn.hazelcast.mcp.config.Edition.COMMUNITY;
import static io.github.srdrcn.hazelcast.mcp.config.Edition.ENTERPRISE;
import static org.junit.jupiter.api.Assertions.*;

class CapabilityRulesTest {

    static final ClientFeatures COMMUNITY_CLIENT = new ClientFeatures("5.7.0", false, false, false);
    static final ClientFeatures OLD_COMMUNITY_CLIENT = new ClientFeatures("5.4.0", false, true, false);
    static final ClientFeatures ENTERPRISE_CLIENT = new ClientFeatures("5.7.0", true, true, true);

    private static Support eval(Capability capability, String version, Edition edition, ClientFeatures client) {
        return CapabilityRules.evaluate(capability, version == null ? null : MemberVersion.of(version), edition, client);
    }

    // --- core structures and SQL: 5.3+, any edition, any client ---------------------------------

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"MAP", "SQL", "QUEUE", "LIST", "SET", "MULTIMAP", "TOPIC", "RINGBUFFER"})
    void coreStructuresAndSqlWorkFrom53OnAnyEdition(Capability capability) {
        for (String version : new String[]{"5.3.0", "5.3.8", "5.4.0", "5.5.0", "5.6.0", "5.7.0"}) {
            assertTrue(eval(capability, version, COMMUNITY, COMMUNITY_CLIENT).isSupported(), capability + " " + version);
            assertTrue(eval(capability, version, ENTERPRISE, ENTERPRISE_CLIENT).isSupported(), capability + " " + version);
        }
    }

    @ParameterizedTest
    @EnumSource(Capability.class)
    void nothingIsSupportedBefore53(Capability capability) {
        Support support = eval(capability, "5.2.5", ENTERPRISE, ENTERPRISE_CLIENT);
        assertTrue(support.isUnsupported(), capability.name());
    }

    @Test
    void unknownVersionIsUndeterminedNotUnsupported() {
        Support support = eval(Capability.MAP, null, COMMUNITY, COMMUNITY_CLIENT);
        assertEquals(Support.Status.UNKNOWN, support.status());
        assertFalse(support.isUnsupported());
        assertFalse(support.isSupported());
    }

    // --- AtomicLong (CP Subsystem) ----------------------------------------------------------------

    @ParameterizedTest(name = "AtomicLong on {0} {1} with a CP-capable client -> supported={2}")
    @CsvSource({
            "5.3.0, COMMUNITY,  true",
            "5.3.8, ENTERPRISE, true",
            "5.4.0, COMMUNITY,  true",
            "5.4.0, ENTERPRISE, true",
            "5.5.0, COMMUNITY,  false",
            "5.5.0, ENTERPRISE, true",
            "5.7.0, COMMUNITY,  false",
            "5.7.0, ENTERPRISE, true",
    })
    void atomicLongByMemberVersionAndEdition(String version, Edition edition, boolean supported) {
        assertEquals(supported, eval(Capability.ATOMIC_LONG, version, edition, ENTERPRISE_CLIENT).isSupported());
        assertEquals(supported, eval(Capability.ATOMIC_LONG, version, edition, OLD_COMMUNITY_CLIENT).isSupported());
    }

    @Test
    void atomicLongNeedsAClientWithCpWhateverTheCluster() {
        for (String version : new String[]{null, "5.3.8", "5.4.0", "5.7.0"}) {
            for (Edition edition : Edition.values()) {
                Support support = eval(Capability.ATOMIC_LONG, version, edition, COMMUNITY_CLIENT);
                assertTrue(support.isUnsupported(), version + " " + edition);
                assertTrue(support.reason().contains("Enterprise client"), support.reason());
            }
        }
    }

    @Test
    void atomicLongOnCommunity55ExplainsTheEditionRule() {
        Support support = eval(Capability.ATOMIC_LONG, "5.5.0", COMMUNITY, ENTERPRISE_CLIENT);
        assertTrue(support.reason().contains("Enterprise-only"), support.reason());
        assertTrue(support.reason().contains("5.5"), support.reason());
    }

    // --- VectorCollection -------------------------------------------------------------------------

    @ParameterizedTest(name = "VectorCollection on {0} {1} with the Enterprise client -> supported={2}")
    @CsvSource({
            "5.3.8, COMMUNITY,  false",
            "5.3.8, ENTERPRISE, false",
            "5.4.0, ENTERPRISE, false",
            "5.5.0, COMMUNITY,  false",
            "5.5.0, ENTERPRISE, true",
            "5.7.0, COMMUNITY,  false",
            "5.7.0, ENTERPRISE, true",
    })
    void vectorCollectionByMemberVersionAndEdition(String version, Edition edition, boolean supported) {
        assertEquals(supported, eval(Capability.VECTOR_COLLECTION, version, edition, ENTERPRISE_CLIENT).isSupported());
    }

    @Test
    void vectorCollectionNeedsTheApiOnTheClasspath() {
        Support support = eval(Capability.VECTOR_COLLECTION, "5.7.0", ENTERPRISE, COMMUNITY_CLIENT);
        assertTrue(support.isUnsupported());
        assertTrue(support.reason().contains("Enterprise client jar"), support.reason());
    }

    @Test
    void vectorCollectionOnACommunityClusterIsRuledOutEvenBeforeTheVersionIsKnown() {
        assertTrue(eval(Capability.VECTOR_COLLECTION, null, COMMUNITY, ENTERPRISE_CLIENT).isUnsupported());
        assertEquals(Support.Status.UNKNOWN,
                eval(Capability.VECTOR_COLLECTION, null, ENTERPRISE, ENTERPRISE_CLIENT).status());
    }

    // --- tool -> capability mapping ---------------------------------------------------------------

    @ParameterizedTest
    @CsvSource({
            "map_get, MAP", "map_entry_set, MAP", "list_structures, MAP",
            "sql_execute, SQL", "sql_show_mappings, SQL",
            "queue_offer, QUEUE", "list_add, LIST", "list_sublist, LIST", "set_add, SET",
            "multimap_put, MULTIMAP", "topic_publish, TOPIC", "ringbuffer_read_many, RINGBUFFER",
            "atomic_compare_and_set, ATOMIC_LONG", "vector_search, VECTOR_COLLECTION",
    })
    void toolsAreAssignedToCapabilities(String tool, Capability expected) {
        assertEquals(expected, Capability.forTool(tool));
    }

    @Test
    void anUnassignedToolIsAnError() {
        assertThrows(IllegalArgumentException.class, () -> Capability.forTool("lock_acquire"));
    }
}
