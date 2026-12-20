package io.quorumdb.gateway;

/** Starts the gateway from QUORUMDB_* environment variables (see .env.example and docs/API.md). */
public final class Main {
    public static void main(String[] args) throws Exception {
        GatewayConfig config;
        try {
            config = GatewayConfig.fromEnv(System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            System.exit(2);
            return;
        }
        java.security.Security.setProperty("networkaddress.cache.ttl", "5"); // containers can change IP on restart
        Gateway g = new Gateway(config).start();
        Runtime.getRuntime().addShutdownHook(new Thread(g::close));
        Thread.currentThread().join();
    }
}
