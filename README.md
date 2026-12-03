# Per-tenant job scheduler

An in-process job scheduler that runs work from multiple tenants on a fixed pool of workers,
without any tenant exceeding its rate limit.

```java
var clock = new FakeClock();                       // or SystemClock.INSTANCE
var scheduler = new TenantJobScheduler(SchedulerConfig.builder()
        .workers(4)
        .tenant("acme",  RateLimit.perSecond(10))
        .tenant("globex", RateLimit.perSecond(10))
        .maxQueuedPerTenant(1_024)
        .clock(clock)
        .build());

JobId id = scheduler.submit(TenantId.of("acme"), () -> doTheThing());
scheduler.cancel(id);
scheduler.status(id);                              // QUEUED | RUNNING | SUCCEEDED | FAILED | CANCELLED
```

## Build and test

```
./mvnw test
```

A JDK 17+ is the only prerequisite — the wrapper fetches Maven itself. If you already have
Maven, `mvn test` is equivalent.

Java 17, Maven, JUnit 5. No other dependencies: the main sources use the JDK standard library
only (C1), and JUnit is test-scope. The full suite — including 400 cancel/pickup race trials and
a 2,400-job concurrent churn test — runs in about two seconds, with no `sleep()` anywhere.

## How it works

```
  submit(tenant, job)
       │  fast path: tenant's queue empty, a worker free, a permit available
       │      └─► claim + hand to a worker on the calling thread, never touching the queue
       └─ otherwise ─► tenant's bounded FIFO queue ─► wake the dispatcher
                                                   └─ or throw QueueFullException

  dispatcher (1 thread)                    workers (N threads)
    round-robin over tenants                 take a claimed job
    skip any with no permit                  run the body
    claim the head job (CAS)                 record SUCCEEDED / FAILED
    consume a permit                         release the worker slot
    hand it to a worker                      wake the dispatcher
    else block until the earliest
      next-permit time, or a signal
```

The dispatcher decides *what* runs; the workers only run it. Concentrating the rate-limit and
fairness decisions in one thread makes the central invariant — a permit is consumed if and only
if a job starts — a property of straight-line code rather than of an interleaving.

Rate limiting is a keyed token bucket in the GCRA formulation: one `long` per tenant, no refill
thread, exact integer arithmetic, so "10/s" admits exactly ten jobs.

Cancellation is a single compare-and-set on the job's status. The only two transitions out of
`QUEUED` are a worker claiming the job and a caller cancelling it, so when they race the
hardware decides and the loser is told it lost.

## Layout

| Path | What it is |
| --- | --- |
| `JobScheduler` | The API: `submit` / `cancel` / `status` / `awaitQuiescence` |
| `TenantJobScheduler` | The implementation: dispatcher, workers, queues, locking |
| `RateLimiter` | The limiter seam (C4) — `tryAcquire` plus "if not, when?" |
| `TokenBucketRateLimiter` | Keyed GCRA token bucket, one `long` of state per tenant |
| `JobRecord` | Per-job state; where the cancel/pickup race is resolved |
| `Clock` / `SystemClock` / `FakeClock` | The only source of time (C2) |
| `SchedulerConfig` | Workers, per-tenant limits, queue cap, retention, clock |

## Documentation

[NOTES.md](NOTES.md) covers the assumptions made, what a production version would add, the main
trade-off weighed, and the AI disclosure. The reasoning behind individual decisions is in the
javadoc on the type each decision belongs to.

## Constraints

| | Constraint | Where it is satisfied |
| --- | --- | --- |
| C1 | Standard library only | `pom.xml` — JUnit is the only dependency, test-scope |
| C2 | Injectable clock, no `sleep()` in tests | `Clock`, `FakeClock`, `awaitQuiescence` |
| C3 | Bounded memory, over-capacity submits fail fast | `maxQueuedPerTenant` + `QueueFullException`, `maxRetainedTerminalJobs`, `Semaphore workerSlots` |
| C4 | Rate limiter behind an interface | `RateLimiter`, injected via a `TenantJobScheduler` constructor |
| C5 | Thread-safe API, a job never runs twice | `JobRecord`'s compare-and-set; `CancelRacesWorkerPickupTest` |
