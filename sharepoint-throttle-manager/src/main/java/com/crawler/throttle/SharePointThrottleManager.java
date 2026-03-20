package com.crawler.throttle;

import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;

/**
 * Thread-safe throttle manager for SharePoint Online / Microsoft Graph API requests.
 * Honors Microsoft's throttling headers:
 * <ul>
 *   <li>{@code Retry-After} (on 429/503 responses)</li>
 *   <li>{@code RateLimit-Limit}, {@code RateLimit-Remaining}, {@code RateLimit-Reset} (proactive rate limiting)</li>
 * </ul>
 */
public class SharePointThrottleManager {

    private static final Logger LOG = Logger.getLogger(SharePointThrottleManager.class.getName());

    /** When remaining/limit falls at or below this ratio, proactively slow down. */
    private static final double SLOWDOWN_THRESHOLD = 0.10;

    /** Default backoff in seconds when Retry-After header is missing on 429/503. */
    private static final int DEFAULT_BACKOFF_SECONDS = 30;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition condition = lock.newCondition();

    /** Epoch millis until which all requests are hard-blocked (set by 429/503). */
    private volatile long blockedUntilEpochMillis = 0;

    /** Rate-limit state from the most recent response headers. */
    private volatile int rateLimitLimit = -1;
    private volatile int rateLimitRemaining = -1;
    /** Epoch millis when the current rate-limit window resets. */
    private volatile long rateLimitResetEpochMillis = 0;

    /**
     * Blocks the calling thread until it is safe to make a request.
     *
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    public void waitForPermission() throws InterruptedException {
        lock.lock();
        try {
            while (true) {
                long now = System.currentTimeMillis();

                // 1. Hard block from 429/503 Retry-After
                if (now < blockedUntilEpochMillis) {
                    long waitMs = blockedUntilEpochMillis - now;
                    LOG.fine(() -> "Hard block active, waiting " + waitMs + " ms");
                    condition.await(waitMs, java.util.concurrent.TimeUnit.MILLISECONDS);
                    continue;
                }

                // 2. Proactive slowdown based on RateLimit headers
                if (rateLimitLimit > 0 && rateLimitRemaining >= 0) {
                    double ratio = (double) rateLimitRemaining / rateLimitLimit;
                    if (ratio <= SLOWDOWN_THRESHOLD && now < rateLimitResetEpochMillis) {
                        long waitMs = rateLimitResetEpochMillis - now;
                        LOG.fine(() -> "Proactive slowdown (remaining ratio=" +
                                String.format("%.2f", ratio) + "), waiting " + waitMs + " ms");
                        condition.await(waitMs, java.util.concurrent.TimeUnit.MILLISECONDS);
                        continue;
                    }
                }

                // Neither condition applies — safe to proceed
                return;
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Processes an HTTP response, extracting throttling headers and updating internal state.
     *
     * @param statusCode the HTTP status code
     * @param headers    response headers (case-insensitive lookup performed internally)
     */
    public void processResponse(int statusCode, Map<String, String> headers) {
        lock.lock();
        try {
            // Always extract RateLimit-* headers when present
            extractRateLimitHeaders(headers);

            if (statusCode == 429 || statusCode == 503) {
                handleThrottleResponse(headers);
            }

            // Wake all waiting threads so they can re-evaluate conditions
            condition.signalAll();
        } finally {
            lock.unlock();
        }
    }

    // ---- internals ----

    private void extractRateLimitHeaders(Map<String, String> headers) {
        String limitStr = getHeaderCaseInsensitive(headers, "RateLimit-Limit");
        String remainingStr = getHeaderCaseInsensitive(headers, "RateLimit-Remaining");
        String resetStr = getHeaderCaseInsensitive(headers, "RateLimit-Reset");

        if (limitStr != null) {
            try {
                rateLimitLimit = Integer.parseInt(limitStr.trim());
            } catch (NumberFormatException ignored) { }
        }
        if (remainingStr != null) {
            try {
                rateLimitRemaining = Integer.parseInt(remainingStr.trim());
            } catch (NumberFormatException ignored) { }
        }
        if (resetStr != null) {
            try {
                int resetSeconds = Integer.parseInt(resetStr.trim());
                rateLimitResetEpochMillis = System.currentTimeMillis() + (resetSeconds * 1000L);
            } catch (NumberFormatException ignored) { }
        }
    }

    private void handleThrottleResponse(Map<String, String> headers) {
        String retryAfterStr = getHeaderCaseInsensitive(headers, "Retry-After");
        long retryAfterMs;
        if (retryAfterStr != null) {
            try {
                retryAfterMs = Long.parseLong(retryAfterStr.trim()) * 1000L;
            } catch (NumberFormatException e) {
                retryAfterMs = DEFAULT_BACKOFF_SECONDS * 1000L;
            }
        } else {
            retryAfterMs = DEFAULT_BACKOFF_SECONDS * 1000L;
        }

        // Use the longer of Retry-After and RateLimit-Reset
        long now = System.currentTimeMillis();
        long candidateFromRetryAfter = now + retryAfterMs;
        long candidateFromReset = rateLimitResetEpochMillis;
        long candidate = Math.max(candidateFromRetryAfter, candidateFromReset);

        // Only extend forward, never shorten
        if (candidate > blockedUntilEpochMillis) {
            blockedUntilEpochMillis = candidate;
            LOG.info(() -> "Throttled — blocked until " + blockedUntilEpochMillis +
                    " (in " + (blockedUntilEpochMillis - System.currentTimeMillis()) + " ms)");
        }
    }

    private static String getHeaderCaseInsensitive(Map<String, String> headers, String name) {
        if (headers == null) return null;
        // Try exact match first (fast path)
        String value = headers.get(name);
        if (value != null) return value;
        // Fall back to case-insensitive scan
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(name)) {
                return entry.getValue();
            }
        }
        return null;
    }

    // ---- package-private getters for test visibility ----

    long getBlockedUntilEpochMillis() {
        return blockedUntilEpochMillis;
    }

    int getRateLimitRemaining() {
        return rateLimitRemaining;
    }
}
