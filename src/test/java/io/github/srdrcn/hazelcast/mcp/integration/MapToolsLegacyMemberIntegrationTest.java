package io.github.srdrcn.hazelcast.mcp.integration;

/** MapTools with the current client jar against a Hazelcast 5.3 member. */
class MapToolsLegacyMemberIntegrationTest extends AbstractMapToolsIntegrationTest {

    @Override
    protected HazelcastTestContainer cluster() {
        return TestClusters.LEGACY;
    }
}
