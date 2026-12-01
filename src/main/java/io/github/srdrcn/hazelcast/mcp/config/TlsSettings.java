package io.github.srdrcn.hazelcast.mcp.config;

/** Resolved TLS settings of one cluster. Store passwords are {@link Secret}s. */
public record TlsSettings(
        boolean enabled,
        String keystore,
        Secret keystorePassword,
        String keystoreType,
        String truststore,
        Secret truststorePassword,
        String truststoreType,
        String protocol,
        boolean mutualAuth
) {
    public static TlsSettings disabled() {
        return new TlsSettings(false, "", Secret.none(), "JKS", "", Secret.none(), "JKS", "TLSv1.3", false);
    }
}
