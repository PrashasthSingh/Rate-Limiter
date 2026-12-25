# Concurrent rate limiter in Java

Limit requests independently for each client in a single JVM. Choose a sliding window for a strict rolling quota or a token bucket for bursts with gradual recovery. The implementation uses the Java standard library.

**Try the concurrency check first.** With 100 clients and a quota of five requests each, the limiter should accept exactly 500 of 10,000 requests, regardless of which worker runs first.

## Run locally

Use a JDK with `javac` and `java` on your PATH. The commands below target Java 17.

```sh
git clone https://github.com/PrashasthSingh/Rate-Limiter.git
cd Rate-Limiter
javac --release 17 -d out src/*.java
java -ea -cp out src.ConcurrentMetricsTest
```

[ConcurrentMetricsTest](src/ConcurrentMetricsTest.java) queues 10,000 tasks on 20 workers and releases them with a start latch. Each client sends 100 requests. An injected clock stays at zero so the window never expires during the test.

| Metric | Expected and observed | Why |
| --- | ---: | --- |
| Accepted | 500 | 100 clients × 5 permits |
| Rejected | 9,500 | 95 excess requests per client |
| Limiters created | 100 | One per client |
| Clients still tracked | 100 | No eviction during the run |
| Rejection rate | 95% | The workload deliberately exceeds the quota |

The test compares independent request counters with the manager snapshot after all tasks finish. It throws an assertion error on a mismatch or a five-second timeout. This checks correctness under contention. It does not measure throughput or latency.

## Choose a policy

| Policy | Example with a millisecond clock | Behavior |
| --- | --- | --- |
| [Sliding window](src/SlidingWindow.java) | `new SlidingWindow(5, 1000, clock)` | Accept up to five requests in the last second. An accepted request at time 0 expires at time 1000. |
| [Token bucket](src/TokenBucket.java) | `new TokenBucket(5, 0.001, clock)` | Start with five tokens and recover one token per second, up to five. Each acceptance costs one token. |

The sliding window stores accepted timestamps in a queue. Each timestamp enters and leaves once, giving amortized O(1) work per request and O(limit) memory per client. The token bucket stores a balance and a timestamp, using O(1) work and space per client.

## Use the manager

The constructors are package-private. Put this example in `src/Example.java` and compile it with the other source files.

```java
package src;

import java.util.concurrent.atomic.AtomicLong;

public class Example {
    public static void main(String[] args) {
        AtomicLong now = new AtomicLong(0);
        RateLimiterManager manager = new RateLimiterManager(
            () -> new SlidingWindow(2, 1000, now::get), now::get
        );

        System.out.println(manager.tryAcquire("alice")); // true
        System.out.println(manager.tryAcquire("alice")); // true
        System.out.println(manager.tryAcquire("alice")); // false
        System.out.println(manager.tryAcquire("bob"));   // true
        now.set(1000);
        System.out.println(manager.tryAcquire("alice")); // true
    }
}
```

For real elapsed time, use a monotonic clock such as `() -> System.nanoTime() / 1_000_000L`. Pass the same clock to the manager and each new limiter. The token refill rate is measured in tokens per clock unit.

## Concurrency and lifecycle

- **Client creation.** [RateLimiterManager](src/RateLimiterManager.java) uses `ConcurrentHashMap.compute` to create or retrieve a client's state, decide on the request and refresh its last access time in one atomic operation for that key. The factory must return a fresh limiter per client.
- **Quota updates.** Both policies synchronize `tryAcquire()` on the limiter instance. The manager also serializes updates for the same key, so removing only the method lock would not isolate the effect of synchronization in a manager-level test.
- **Eviction.** Call `evictInactiveClients(ttl)` periodically. The manager waits for the longer of the requested TTL and the policy's safe idle time, so recreating a client cannot prematurely reset its quota. Rejected attempts also refresh last access.
- **Metrics.** [Counters](src/RateLimiterMetrics.java) use `LongAdder`. Read a [snapshot](src/MetricsSnapshot.java) after workers finish for exact comparisons. During updates, counters may reflect slightly different instants.

State lives in memory. Restarting the JVM resets quotas, and separate JVMs enforce separate limits. The client map can grow without bound if callers never trigger eviction.

## Additional checks

```sh
java -ea -cp out src.SlidingWindowTest
java -ea -cp out src.TokenBucketTest
java -ea -cp out src.EvictionTest
java -ea -cp out src.MetricsTest
java -ea -cp out src.ConcurrencyTest
```

The sliding window and token bucket tests print pass/fail summaries. The single-client concurrency demo currently runs 1,000 attempts on ten workers. With a fixed clock, look for five acceptances, 995 rejections and one limiter creation.

### Earlier synchronization experiment

The [original report](https://github.com/PrashasthSingh/Rate-Limiter/blob/131be7741e5b999ea33e23488cdbbfc011fd382a/README.md) recorded 84 failed runs out of 100 without synchronization and zero failed runs out of 100 with synchronization. Those percentages describe **failed runs**, not rejected requests. The commands above exercise the current synchronized implementation and do not reproduce the historical comparison.
