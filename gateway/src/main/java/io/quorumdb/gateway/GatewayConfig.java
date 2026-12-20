package io.quorumdb.gateway;

import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Gateway settings, from QUORUMDB_* environment variables. Node ids and addresses are fixed here;
 * visitors can never supply an address.
 *
 * @param nodes id -> host:port of the node's client port
 * @param adminNodes id -> host:port of the node's private admin port (fault switch)
 * @param supervisors id -> http://host:port of the node container's supervisor
 */
public record GatewayConfig(int port, Map<String, String> nodes, Map<String, String> adminNodes,
                            Map<String, String> supervisors, Optional<String> adminToken, Optional<Path> webDir,
                            int rateLimitPerSecond) {
    public GatewayConfig {
        if (nodes.isEmpty()) throw new IllegalArgumentException("QUORUMDB_NODES is required (id=host:port,...)");
        if (adminToken.isPresent() && adminToken.get().length() < 16)
            throw new IllegalArgumentException("QUORUMDB_ADMIN_TOKEN must be at least 16 characters");
        nodes = Collections.unmodifiableMap(new LinkedHashMap<>(nodes));  // keeps the configured order (n1, n2, n3)
        adminNodes = Collections.unmodifiableMap(new LinkedHashMap<>(adminNodes));  // keeps the configured order (n1, n2, n3)
        supervisors = Collections.unmodifiableMap(new LinkedHashMap<>(supervisors));  // keeps the configured order (n1, n2, n3)
    }

    /** Experiments need a token plus an admin port and a supervisor for every node. */
    public boolean labEnabled() {
        return adminToken.isPresent() && adminNodes.keySet().equals(nodes.keySet()) && supervisors.keySet().equals(nodes.keySet());
    }

    @Override public String toString() {
        return "GatewayConfig[port=" + port + ", nodes=" + nodes + ", lab=" + (labEnabled() ? "enabled" : "disabled")
                + ", web=" + webDir.map(Path::toString).orElse("none") + ", rateLimit=" + rateLimitPerSecond + "/s]";
    }

    static GatewayConfig fromEnv(Map<String, String> env) {
        return new GatewayConfig(Integer.parseInt(env.getOrDefault("QUORUMDB_GATEWAY_PORT", "8080")),
                map(env.get("QUORUMDB_NODES")), map(env.get("QUORUMDB_ADMIN_NODES")), map(env.get("QUORUMDB_SUPERVISORS")),
                Optional.ofNullable(env.get("QUORUMDB_ADMIN_TOKEN")).filter(t -> !t.isBlank()),
                Optional.ofNullable(env.get("QUORUMDB_WEB_DIR")).filter(d -> !d.isBlank()).map(Path::of),
                Integer.parseInt(env.getOrDefault("QUORUMDB_RATE_LIMIT", "50")));
    }

    /** Ordered map so node cards appear in configuration order. */
    static Map<String, String> map(String spec) {
        Map<String, String> out = new LinkedHashMap<>();
        if (spec == null || spec.isBlank()) return out;
        for (String part : spec.split(",")) {
            String[] kv = part.trim().split("=", 2);
            if (kv.length != 2 || kv[0].isBlank() || kv[1].isBlank()) throw new IllegalArgumentException("bad entry " + part + " (want id=address)");
            out.put(kv[0], kv[1]);
        }
        return out;
    }
}
