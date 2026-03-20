package com.crawler.throttle;

import io.github.cdimascio.dotenv.Dotenv;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class CrawlerThrottleTest {

    protected static Dotenv dotenv;

    @BeforeAll
    static void loadEnv() {
        dotenv = Dotenv.configure()
                .directory("../..") // resolve .env from workspace root
                .ignoreIfMissing()
                .load();
    }

    @Test
    @Timeout(value = 120)
    void testBasicThrottleAndRecovery() throws InterruptedException {
        int threadCount = 10;
        int requestsPerThread = 5;
        int totalExpected = threadCount * requestsPerThread;

        // Low limit (10 per 5s window) with short retry-after (2s) ensures throttling occurs
        // but completes within a reasonable time
        DummySharePointServer server = new DummySharePointServer(10, 5, 2);
        SharePointThrottleManager throttleManager = new SharePointThrottleManager();

        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch completionLatch = new CountDownLatch(threadCount);
        AtomicInteger completedRequests = new AtomicInteger(0);

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    startLatch.await(); // all threads burst simultaneously
                    for (int r = 0; r < requestsPerThread; r++) {
                        throttleManager.waitForPermission();
                        DummySharePointServer.SimulatedResponse response = server.handleRequest();
                        throttleManager.processResponse(response.statusCode(), response.headers());
                        completedRequests.incrementAndGet();

                        System.out.println("[Basic] Thread-" + threadId +
                                " request " + (r + 1) + " → " + response.statusCode());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    completionLatch.countDown();
                }
            });
        }

        // Fire all threads at once to guarantee burst exceeds the limit
        startLatch.countDown();

        boolean finished = completionLatch.await(60, TimeUnit.SECONDS);
        executor.shutdownNow();

        assertTrue(finished, "All threads should complete within 60 seconds (no thread hung)");
        assertTrue(server.getThrottledRequests().get() > 0,
                "Throttling should have occurred at least once");

        int totalHandled = server.getSuccessfulRequests().get() + server.getThrottledRequests().get();
        assertEquals(totalExpected, totalHandled,
                "Total requests (successful + throttled) should equal " + totalExpected);

        System.out.println("[Basic] Successful: " + server.getSuccessfulRequests().get() +
                ", Throttled: " + server.getThrottledRequests().get());
    }

    @Test
    @Timeout(value = 120)
    void testHighConcurrencyNoHang() throws InterruptedException {
        int threadCount = 50;
        int requestsPerThread = 10;
        int totalExpected = threadCount * requestsPerThread;

        DummySharePointServer server = new DummySharePointServer(50, 5);
        SharePointThrottleManager throttleManager = new SharePointThrottleManager();

        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch completionLatch = new CountDownLatch(threadCount);
        AtomicInteger completedRequests = new AtomicInteger(0);

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    startLatch.await(); // all threads start simultaneously
                    for (int r = 0; r < requestsPerThread; r++) {
                        throttleManager.waitForPermission();
                        DummySharePointServer.SimulatedResponse response = server.handleRequest();
                        throttleManager.processResponse(response.statusCode(), response.headers());
                        completedRequests.incrementAndGet();

                        if (r == requestsPerThread - 1) {
                            System.out.println("[HighConc] Thread-" + threadId + " finished all requests");
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    completionLatch.countDown();
                }
            });
        }

        // Fire!
        startLatch.countDown();

        boolean finished = completionLatch.await(120, TimeUnit.SECONDS);
        executor.shutdownNow();

        assertTrue(finished, "All 50 threads should complete within 120 seconds (no hang)");

        int totalHandled = server.getSuccessfulRequests().get() + server.getThrottledRequests().get();
        assertEquals(totalExpected, totalHandled,
                "Total handled requests should equal " + totalExpected);

        double throttleRatio = (double) server.getThrottledRequests().get() / totalHandled * 100;
        System.out.println("[HighConc] Successful: " + server.getSuccessfulRequests().get() +
                ", Throttled: " + server.getThrottledRequests().get() +
                String.format(" (%.1f%% throttled)", throttleRatio));
    }

    @Test
    @Timeout(value = 120)
    void testRetryAfterHonored() throws InterruptedException {
        int retryAfterSeconds = 2;
        DummySharePointServer server = new DummySharePointServer(5, 3, retryAfterSeconds);
        SharePointThrottleManager throttleManager = new SharePointThrottleManager();

        int totalRequests = 10;
        long startTime = System.currentTimeMillis();

        for (int i = 0; i < totalRequests; i++) {
            throttleManager.waitForPermission();
            DummySharePointServer.SimulatedResponse response = server.handleRequest();
            throttleManager.processResponse(response.statusCode(), response.headers());

            System.out.println("[RetryAfter] Request " + (i + 1) + " → " + response.statusCode());
        }

        long elapsedMs = System.currentTimeMillis() - startTime;
        System.out.println("[RetryAfter] Total elapsed: " + elapsedMs + " ms");

        // With 5 requests per 3-second window and 10 total requests,
        // we must wait through at least one retry-after period.
        long minimumExpectedMs = retryAfterSeconds * 1000L;
        assertTrue(elapsedMs >= minimumExpectedMs,
                "Elapsed time (" + elapsedMs + " ms) should be >= " + minimumExpectedMs +
                        " ms to prove Retry-After was honored");

        int totalHandled = server.getSuccessfulRequests().get() + server.getThrottledRequests().get();
        assertEquals(totalRequests, totalHandled,
                "All " + totalRequests + " requests should have been handled");

        System.out.println("[RetryAfter] Successful: " + server.getSuccessfulRequests().get() +
                ", Throttled: " + server.getThrottledRequests().get());
    }

    @Test
    @Timeout(value = 120)
    void testProactiveSlowdown() throws InterruptedException {
        int threadCount = 20;
        int requestsPerThread = 10;
        int totalExpected = threadCount * requestsPerThread;

        DummySharePointServer server = new DummySharePointServer(100, 10);
        SharePointThrottleManager throttleManager = new SharePointThrottleManager();

        CountDownLatch completionLatch = new CountDownLatch(threadCount);

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    for (int r = 0; r < requestsPerThread; r++) {
                        throttleManager.waitForPermission();
                        DummySharePointServer.SimulatedResponse response = server.handleRequest();
                        throttleManager.processResponse(response.statusCode(), response.headers());

                        if (r == requestsPerThread - 1) {
                            System.out.println("[Proactive] Thread-" + threadId + " done");
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    completionLatch.countDown();
                }
            });
        }

        boolean finished = completionLatch.await(120, TimeUnit.SECONDS);
        executor.shutdownNow();

        assertTrue(finished, "All threads should complete within timeout");

        int throttled = server.getThrottledRequests().get();
        int totalHandled = server.getSuccessfulRequests().get() + throttled;

        double throttlePercent = (double) throttled / totalHandled * 100;
        System.out.println("[Proactive] Successful: " + server.getSuccessfulRequests().get() +
                ", Throttled: " + throttled +
                String.format(" (%.1f%% throttled)", throttlePercent));

        assertTrue(throttled < totalExpected * 0.20,
                "Throttled requests (" + throttled + ") should be less than 20% of total (" +
                        totalExpected + ") thanks to proactive slowdown");
    }
}
