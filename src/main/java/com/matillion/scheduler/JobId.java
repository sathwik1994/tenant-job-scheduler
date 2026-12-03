package com.matillion.scheduler;

/**
 * Opaque handle returned by {@link JobScheduler#submit}. Backed by a scheduler-local
 * monotonic counter rather than a UUID: ids are only meaningful within one scheduler
 * instance, and a long keeps the per-job footprint small (C3).
 */
public record JobId(long value) {

    @Override
    public String toString() {
        return "job-" + value;
    }
}
