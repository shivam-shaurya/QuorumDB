package io.quorumdb.gateway;

/** Global token bucket for the public command endpoint (demo limit). Thread-safe. */
final class RateLimiter {
    private final double perSecond, burst;
    private double tokens;
    private long lastNanos = System.nanoTime();

    RateLimiter(int perSecond) {
        this.perSecond = perSecond;
        this.burst = Math.max(1, perSecond * 2.0);
        this.tokens = burst;
    }

    synchronized boolean tryAcquire() {
        long now = System.nanoTime();
        tokens = Math.min(burst, tokens + (now - lastNanos) / 1e9 * perSecond);
        lastNanos = now;
        if (tokens < 1) return false;
        tokens -= 1;
        return true;
    }
}
