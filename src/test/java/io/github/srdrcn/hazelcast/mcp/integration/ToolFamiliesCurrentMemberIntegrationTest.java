package io.github.srdrcn.hazelcast.mcp.integration;

/** All tool families with the current client jar against a current 5.x member. */
class ToolFamiliesCurrentMemberIntegrationTest extends AbstractToolFamiliesIntegrationTest {

    @Override
    protected HazelcastTestContainer cluster() {
        return TestClusters.CURRENT;
    }

    @Override
    protected String expectedMajorMinor() {
        return "5.7";
    }
}
