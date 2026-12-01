package io.github.srdrcn.hazelcast.mcp.capability;

import com.hazelcast.version.MemberVersion;
import io.github.srdrcn.hazelcast.mcp.connection.ClientFeatures;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterConnection;
import io.github.srdrcn.hazelcast.mcp.connection.ClusterRegistry;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds the JSON-ready description of the configured clusters that the {@code list_clusters} tool
 * and the {@code hazelcast://clusters} resource return. Contains no secrets and no credentials.
 */
public final class ClusterDescriber {

    private ClusterDescriber() {
    }

    public static Map<String, Object> describeAll(ClusterRegistry registry) {
        ClientFeatures client = registry.clientFeatures();
        Map<String, Object> clientInfo = new LinkedHashMap<>();
        clientInfo.put("version", client.version());
        clientInfo.put("edition", client.editionLabel().toLowerCase());

        List<Map<String, Object>> clusters = new ArrayList<>();
        for (ClusterConnection connection : registry.all()) {
            clusters.add(describe(connection, client));
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("clusterCount", clusters.size());
        result.put("client", clientInfo);
        result.put("clusters", clusters);
        return result;
    }

    public static Map<String, Object> describe(ClusterConnection connection, ClientFeatures client) {
        boolean connected = connection.isConnected();
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("id", connection.id());
        info.put("clusterName", connection.settings().clusterName());
        info.put("status", connection.state().name());
        info.put("connected", connected);
        info.put("version", connection.memberVersion().map(MemberVersion::toString).orElse(null));
        info.put("edition", connection.settings().edition().label());
        info.put("memberCount", connection.memberCount());

        List<String> supported = new ArrayList<>();
        List<String> undetermined = new ArrayList<>();
        Map<String, String> unsupported = new LinkedHashMap<>();
        CapabilityRules.evaluateAll(connection, client).forEach((capability, support) -> {
            switch (support.status()) {
                case SUPPORTED -> supported.add(capability.key());
                case UNSUPPORTED -> unsupported.put(capability.key(), support.reason());
                case UNKNOWN -> undetermined.add(capability.key());
            }
        });
        info.put("capabilities", supported);
        if (!undetermined.isEmpty()) {
            info.put("undeterminedCapabilities", undetermined);
        }
        if (!unsupported.isEmpty()) {
            info.put("unsupportedCapabilities", unsupported);
        }
        if (!connected && connection.lastError() != null) {
            info.put("error", connection.lastError());
        }
        return info;
    }
}
