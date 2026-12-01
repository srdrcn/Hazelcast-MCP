package io.github.srdrcn.hazelcast.mcp.capability;

/**
 * A group of tools that depends on the same Hazelcast feature. Whether a capability is usable is
 * decided per cluster by {@link CapabilityRules}.
 */
public enum Capability {
    MAP("map", "Map"),
    SQL("sql", "SQL"),
    QUEUE("queue", "Queue"),
    LIST("list", "List"),
    SET("set", "Set"),
    MULTIMAP("multimap", "MultiMap"),
    TOPIC("topic", "Topic"),
    RINGBUFFER("ringbuffer", "Ringbuffer"),
    ATOMIC_LONG("atomic_long", "AtomicLong (CP Subsystem)"),
    VECTOR_COLLECTION("vector_collection", "VectorCollection");

    private final String key;
    private final String label;

    Capability(String key, String label) {
        this.key = key;
        this.label = label;
    }

    /** Stable machine-readable name used in {@code list_clusters} output. */
    public String key() {
        return key;
    }

    /** Human-readable name used in messages. */
    public String label() {
        return label;
    }

    /**
     * The capability a tool belongs to, derived from its name.
     *
     * @throws IllegalArgumentException for a tool that has not been assigned to a capability, so that
     *                                  a new tool cannot slip past the capability check unnoticed
     */
    public static Capability forTool(String toolName) {
        if ("list_structures".equals(toolName)) {
            return MAP; // cluster discovery: available wherever the core structures are
        }
        int underscore = toolName.indexOf('_');
        String prefix = underscore > 0 ? toolName.substring(0, underscore) : toolName;
        return switch (prefix) {
            case "map" -> MAP;
            case "sql" -> SQL;
            case "queue" -> QUEUE;
            case "list" -> LIST;
            case "set" -> SET;
            case "multimap" -> MULTIMAP;
            case "topic" -> TOPIC;
            case "ringbuffer" -> RINGBUFFER;
            case "atomic" -> ATOMIC_LONG;
            case "vector" -> VECTOR_COLLECTION;
            default -> throw new IllegalArgumentException("Tool '" + toolName + "' is not assigned to a capability");
        };
    }
}
