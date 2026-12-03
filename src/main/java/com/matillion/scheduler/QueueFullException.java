package com.matillion.scheduler;

import java.util.concurrent.RejectedExecutionException;

/**
 * Thrown by {@link JobScheduler#submit} when a tenant's queue is at capacity (C3).
 *
 * <p>Extends {@link RejectedExecutionException} — the JDK's existing vocabulary for "this
 * executor will not take your work" — so callers already handling rejection from a
 * {@code ThreadPoolExecutor} need no new catch block.
 *
 * <p>Unchecked, and thrown before the submitting thread does anything else: back-pressure
 * that blocks the caller is the failure mode C3 exists to prevent, because a blocked
 * submitter holds whatever resource it was carrying (a request thread, a connection) while
 * it waits.
 */
public class QueueFullException extends RejectedExecutionException {

    private static final long serialVersionUID = 1L;

    private final transient TenantId tenant;
    private final int capacity;

    public QueueFullException(TenantId tenant, int capacity) {
        super("queue for tenant " + tenant + " is full (capacity " + capacity + ")");
        this.tenant = tenant;
        this.capacity = capacity;
    }

    public TenantId tenant() {
        return tenant;
    }

    public int capacity() {
        return capacity;
    }
}
