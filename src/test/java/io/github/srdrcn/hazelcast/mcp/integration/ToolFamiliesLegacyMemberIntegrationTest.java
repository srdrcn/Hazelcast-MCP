package io.github.srdrcn.hazelcast.mcp.integration;

/** All tool families with the current client jar against a Hazelcast 5.3 member. */
class ToolFamiliesLegacyMemberIntegrationTest extends AbstractToolFamiliesIntegrationTest {

    @Override
    protected HazelcastTestContainer cluster() {
        return TestClusters.LEGACY;
    }

    @Override
    protected String expectedMajorMinor() {
        return "5.3";
    }
}
