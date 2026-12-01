package io.github.srdrcn.hazelcast.mcp.integration;

/** MapTools with the current client jar against a current 5.x member. */
class MapToolsCurrentMemberIntegrationTest extends AbstractMapToolsIntegrationTest {

    @Override
    protected HazelcastTestContainer cluster() {
        return TestClusters.CURRENT;
    }
}
