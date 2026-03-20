package com.crawler.throttle;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Simulates SharePoint Online throttling behavior.
 * Tracks request counts and enforces rate limits, returning appropriate
 * status codes and headers just like the real service would.
 */
public class DummySharePointServer {

    /** Simulated HTTP response with status code and headers. */
    public static record SimulatedResponse(int statusCode, Map<String, String> headers) { }

    private final int rateLimitPerWindow;
    private final int windowSeconds;
    private final int retryAfterSeconds;

    private final AtomicInteger windowRequestCount = new AtomicInteger(0);
    private final AtomicInteger successfulRequests = new AtomicInteger(0);
    private final AtomicInteger throttledRequests = new AtomicInteger(0);

    /** Epoch millis when the current window started. */
    private volatile long windowStartMillis;

    private final Object windowLock = new Object();

    /**
     * @param rateLimitPerWindow max requests allowed per window before throttling
     * @param windowSeconds      duration of each rate-limit window in seconds
     */
    public DummySharePointServer(int rateLimitPerWindow, int windowSeconds) {
        this(rateLimitPerWindow, windowSeconds, 5);
    }

    /**
     * @param rateLimitPerWindow max requests allowed per window before throttling
     * @param windowSeconds      duration of each rate-limit window in seconds
     * @param retryAfterSeconds  value to return in the Retry-After header on 429
     */
    public DummySharePointServer(int rateLimitPerWindow, int windowSeconds, int retryAfterSeconds) {
        this.rateLimitPerWindow = rateLimitPerWindow;
        this.windowSeconds = windowSeconds;
        this.retryAfterSeconds = retryAfterSeconds;
        this.windowStartMillis = System.currentTimeMillis();
    }

    /**
     * Simulates handling an incoming request. Thread-safe for concurrent access.
     *
     * @return a {@link SimulatedResponse} with the appropriate status code and headers
     */
    public SimulatedResponse handleRequest() {
        synchronized (windowLock) {
            maybeResetWindow();

            int currentCount = windowRequestCount.incrementAndGet();
            int remaining = Math.max(0, rateLimitPerWindow - currentCount);
            int resetSeconds = secondsUntilWindowReset();

            Map<String, String> headers = new HashMap<>();

            if (currentCount > rateLimitPerWindow) {
                // Over the limit → 429
                throttledRequests.incrementAndGet();
                headers.put("Retry-After", String.valueOf(retryAfterSeconds));
                headers.put("RateLimit-Limit", String.valueOf(rateLimitPerWindow));
                headers.put("RateLimit-Remaining", "0");
                headers.put("RateLimit-Reset", String.valueOf(Math.max(resetSeconds, retryAfterSeconds)));
                return new SimulatedResponse(429, headers);
            }

            // At or above 80% of the limit → include RateLimit headers on 200
            if (currentCount >= rateLimitPerWindow * 0.80) {
                headers.put("RateLimit-Limit", String.valueOf(rateLimitPerWindow));
                headers.put("RateLimit-Remaining", String.valueOf(remaining));
                headers.put("RateLimit-Reset", String.valueOf(resetSeconds));
            }

            successfulRequests.incrementAndGet();
            return new SimulatedResponse(200, headers);
        }
    }

    /** Resets the window if enough time has elapsed. Must be called under windowLock. */
    private void maybeResetWindow() {
        long elapsed = System.currentTimeMillis() - windowStartMillis;
        if (elapsed >= windowSeconds * 1000L) {
            windowStartMillis = System.currentTimeMillis();
            windowRequestCount.set(0);
        }
    }

    /** Seconds remaining until the current window resets. Must be called under windowLock. */
    private int secondsUntilWindowReset() {
        long elapsed = System.currentTimeMillis() - windowStartMillis;
        long remainingMs = (windowSeconds * 1000L) - elapsed;
        return Math.max(1, (int) Math.ceil(remainingMs / 1000.0));
    }

    public AtomicInteger getSuccessfulRequests() {
        return successfulRequests;
    }

    public AtomicInteger getThrottledRequests() {
        return throttledRequests;
    }
}
