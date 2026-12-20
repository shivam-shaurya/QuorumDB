package io.quorumdb.node;

/**
 * Starts one node. Example:
 * {@code quorumdb-node --id n1 --data-dir /data --client-port 7001 --peer-port 7101 --peers n2=host2:7101,n3=host3:7101}
 * Every flag can also be given as QUORUMDB_<FLAG> (e.g. QUORUMDB_PEERS).
 */
public final class Main {
    public static void main(String[] args) throws Exception {
        NodeConfig config;
        try {
            config = NodeConfig.parse(args, System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            System.exit(2);
            return;
        }
        // Peers are found by DNS name; containers can come back with a different IP. Don't cache for 30 s.
        java.security.Security.setProperty("networkaddress.cache.ttl", "5");
        java.security.Security.setProperty("networkaddress.cache.negative.ttl", "1");
        // Fail closed: on storage error or safety violation the process exits; restart runs recovery.
        NodeServer server = NodeServer.start(config, t -> Runtime.getRuntime().halt(70));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try { server.close(); } catch (Exception e) { NodeServer.log("shutdown error: " + e); }
        }));
        Thread.currentThread().join();
    }
}
