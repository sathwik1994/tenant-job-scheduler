package com.matillion.scheduler;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable configuration for a {@link TenantJobScheduler}.
 *
 * <h2>Why the tenant set is fixed at construction</h2>
 * Every bound in this scheduler is derived from it. With {@code T} tenants, {@code W}
 * workers and a per-tenant queue cap of {@code Q}, live memory is at most
 * {@code T * Q} queued records + {@code W} in flight + the retained terminal records —
 * a number that can be computed before the process starts. Allowing tenants to appear
 * dynamically would make {@code T} unbounded and with it the memory ceiling, which is
 * exactly what C3 forbids. Onboarding a tenant is therefore a deliberate act
 * (build a new config), not a side effect of a stray {@code submit}.
 */
public final class SchedulerConfig {

    private final int workers;
    private final Map<TenantId, RateLimit> rateLimits;
    private final List<TenantId> tenants;
    private final int maxQueuedPerTenant;
    private final int maxRetainedTerminalJobs;
    private final Clock clock;

    private SchedulerConfig(Builder builder) {
        this.workers = builder.workers;
        this.rateLimits = Map.copyOf(builder.rateLimits);
        // Map.copyOf does not preserve iteration order, so declaration order is captured
        // separately: it is the dispatcher's round-robin scan order, and an order that
        // varied with hash layout would make a failing concurrency test unreproducible.
        this.tenants = List.copyOf(builder.rateLimits.keySet());
        this.maxQueuedPerTenant = builder.maxQueuedPerTenant;
        this.maxRetainedTerminalJobs = builder.maxRetainedTerminalJobs;
        this.clock = builder.clock;

        if (workers <= 0) {
            throw new IllegalArgumentException("workers must be positive, got " + workers);
        }
        if (rateLimits.isEmpty()) {
            throw new IllegalArgumentException("at least one tenant must be configured");
        }
        if (maxQueuedPerTenant <= 0) {
            throw new IllegalArgumentException(
                    "maxQueuedPerTenant must be positive, got " + maxQueuedPerTenant);
        }
        if (maxRetainedTerminalJobs <= 0) {
            throw new IllegalArgumentException(
                    "maxRetainedTerminalJobs must be positive, got " + maxRetainedTerminalJobs);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public int workers() {
        return workers;
    }

    public Map<TenantId, RateLimit> rateLimits() {
        return rateLimits;
    }

    /** @return the configured tenants, in declaration order. */
    public List<TenantId> tenants() {
        return tenants;
    }

    public int maxQueuedPerTenant() {
        return maxQueuedPerTenant;
    }

    public int maxRetainedTerminalJobs() {
        return maxRetainedTerminalJobs;
    }

    public Clock clock() {
        return clock;
    }

    /** @return the worst-case number of job records this configuration can hold alive. */
    public long memoryCeilingInJobRecords() {
        return (long) rateLimits.size() * maxQueuedPerTenant + workers + maxRetainedTerminalJobs;
    }

    public static final class Builder {

        // Insertion-ordered so the dispatcher's round-robin scan order is the order the
        // operator declared, which makes a failing test reproducible rather than
        // hash-order-dependent.
        private final Map<TenantId, RateLimit> rateLimits = new LinkedHashMap<>();
        private int workers = Runtime.getRuntime().availableProcessors();
        private int maxQueuedPerTenant = 1_024;
        private int maxRetainedTerminalJobs = 10_000;
        private Clock clock = SystemClock.INSTANCE;

        public Builder workers(int workers) {
            this.workers = workers;
            return this;
        }

        public Builder tenant(TenantId tenant, RateLimit limit) {
            rateLimits.put(
                    Objects.requireNonNull(tenant, "tenant"),
                    Objects.requireNonNull(limit, "limit"));
            return this;
        }

        public Builder tenant(String tenant, RateLimit limit) {
            return tenant(TenantId.of(tenant), limit);
        }

        /** Queue depth per tenant; a submit beyond it throws {@link QueueFullException}. */
        public Builder maxQueuedPerTenant(int maxQueuedPerTenant) {
            this.maxQueuedPerTenant = maxQueuedPerTenant;
            return this;
        }

        /**
         * How many finished jobs keep an addressable {@link JobStatus}. Beyond this the
         * oldest terminal records are dropped and {@link JobScheduler#status} throws
         * {@link UnknownJobException}; without a cap, a long-lived scheduler's status map
         * grows without limit (C3).
         */
        public Builder maxRetainedTerminalJobs(int maxRetainedTerminalJobs) {
            this.maxRetainedTerminalJobs = maxRetainedTerminalJobs;
            return this;
        }

        public Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        public SchedulerConfig build() {
            return new SchedulerConfig(this);
        }
    }
}
