package src;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class ConcurrentMetricsTest {
    public static void main(String[] args) throws InterruptedException {

        AtomicLong time = new AtomicLong(0);

        RateLimiterManager manager = new RateLimiterManager(
                () -> new SlidingWindow(5, 1000, time::get),
                time::get);

        ExecutorService executor = Executors.newFixedThreadPool(20);

        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(10000);

        AtomicInteger accepted = new AtomicInteger(0);
        AtomicInteger rejected = new AtomicInteger(0);
        try {
            for (int i = 0; i < 10000; i++) {
                String id = "Client-" + (i % 100);

                executor.execute(() -> {
                    try {
                        start.await();
                        if (manager.tryAcquire(id))
                            accepted.incrementAndGet();
                        else
                            rejected.incrementAndGet();
                    } catch (Exception e) {
                        e.printStackTrace();
                    } finally {
                        done.countDown();
                    }
                });
            }

            start.countDown();

            if (!done.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Test timed out");
            }
            MetricsSnapshot snapshot = manager.getMetricsSnapshot();

            if (snapshot.getTotalRequests() != 10000) {
                throw new AssertionError("Total request count mismatch");
            }

            if (snapshot.getAcceptedRequests() != accepted.get()) {
                throw new AssertionError("accepted request count mismatch");
            }

            if (snapshot.getRejectedRequests() != rejected.get()) {
                throw new AssertionError("rejected request count mismatch");
            }

            if (snapshot.getCreatedLimiters() != 100) {
                throw new AssertionError("Created limit count mismatch");
            }

            if (snapshot.getTrackedClients() != 100) {
                throw new AssertionError("client track count mismatch");
            }

            if (snapshot.getEvictedClients() != 0) {
                throw new AssertionError("eviction count mismatch");
            }

            if (accepted.get() != 500) {
                throw new AssertionError("Rate limit violated");
            }

            if (rejected.get() != 9500) {
                throw new AssertionError("Incorrect rejection count");
            }

            System.out.println("Total: " + snapshot.getTotalRequests());
            System.out.println("Accepted: " + snapshot.getAcceptedRequests());
            System.out.println("Rejected: " + snapshot.getRejectedRequests());
            System.out.println("Created: " + snapshot.getCreatedLimiters());
            System.out.println("Tracked: " + snapshot.getTrackedClients());
            System.out.println("Evicted: " + snapshot.getEvictedClients());
            System.out.println("Rejection Rate: " + snapshot.getRejectionRate());

            System.out.println("All concurrent metrics tests passed");

        } finally {
            executor.shutdownNow();
        }

    }
}
