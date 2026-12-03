# NOTES

- **AI disclosure.** Built with Claude (Claude Code) as a pair: I drove the design decisions
  — single dispatcher, GCRA limiter, the submit fast path, CAS-based cancellation — and used
  the model to draft implementation and test code against those decisions, then reviewed and
  corrected it. Two defects it introduced were caught by running the suite rather than by
  reading it: a test that over-filled a queue it had itself capped, and a race test whose
  jitter window was three orders of magnitude too narrow to ever observe a worker winning.

- **Assumption — status needs a `FAILED` state.** The brief lists four statuses. A job body is
  arbitrary user code and may throw; reporting that as `SUCCEEDED` would be a lie, and
  swallowing it would lose the cause. `FAILED` is additive — no example's expectations change.

- **Assumption — a failed job still costs a permit.** It occupied a worker and did work. If
  failures were free, a tenant whose jobs all throw would run unthrottled.

- **Assumption — `cancel` does not interrupt a running job.** It returns `false` once a job is
  `RUNNING`. Interrupting arbitrary user code needs the job's cooperation to be safe, which is
  a larger API (a cancellation token passed into `Job.run`) than this exercise calls for.

- **Assumption — the tenant set is fixed at construction.** Every memory bound is derived from
  it, so `SchedulerConfig.memoryCeilingInJobRecords()` is a number you can read before the
  process starts. Submitting for an unconfigured tenant throws rather than silently inventing
  a default limit, which would be a quota bypass.

- **Assumption — `awaitQuiescence` is public API, not a test backdoor.** Tests need a
  deterministic point at which to assert, and "no job is running and every queued job is held
  by its limiter rather than a busy worker" is both that point and a genuinely useful signal
  for graceful drain and health checks. It is a condition wait, not a sleep: it returns the
  instant the condition holds, and its timeout only exists so a wedged scheduler fails a test
  instead of hanging it.

- **Design — the submit fast path is a correctness feature, not an optimisation.** If a
  runnable job had to pass through the queue, whether it occupied a queue slot would depend on
  whether the dispatcher had drained it yet, making Example 4's queue-full boundary a race.
  A job that can run immediately never enters the queue, so queue depth is a function of the
  calls made, not of thread timing.

- **Trade-off I weighed — one dispatcher thread vs. workers that pull for themselves.** The
  rate-limit decision and the fairness decision are the same decision, and answering it needs a
  coherent view of every tenant's queue and permit state at one instant. One dispatcher makes
  "a permit is consumed if and only if a job starts" a property of straight-line code instead of
  an interleaving, and leaves workers knowing nothing about tenants or limits. The cost is a
  single-threaded decision point: one decision is a few array reads and a CAS, so it tops out
  around 10^5–10^6/s, far above what N workers running real jobs consume — but it is a ceiling,
  and a genuinely huge tenant count would make the O(T) round-robin scan the thing to fix first
  (a heap keyed on next-permit time). The alternative removes the ceiling but spreads the
  central invariant across N threads and makes fairness materially harder.

- **What a production version would add.** Graceful drain in `close()` (it currently interrupts);
  observability — per-tenant queue depth, wait-time and throttle-rate metrics, which is what you
  actually need to tune a limit; durable state so queued work survives a restart; a distributed
  limiter (Redis token bucket or a lease protocol) once there is more than one process, since
  per-process limits multiply by replica count; per-job timeouts; priorities within a tenant;
  and TTL-based rather than count-based retention of terminal statuses.

- **Known limit.** A cancelled job's queue entry is a tombstone, swept when it reaches the head.
  It still counts against the tenant's cap until then, so memory stays bounded, but a workload
  that cancels from the middle of a deep queue holds capacity it is not using. Removal on cancel
  would make cancel O(n) in queue depth; an index from `JobId` to queue node would make it O(1)
  at the cost of a linked structure.
