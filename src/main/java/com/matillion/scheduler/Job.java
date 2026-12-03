package com.matillion.scheduler;

/**
 * A unit of work. Deliberately not {@link Runnable}: allowing a checked exception means
 * callers do not have to wrap every {@code IOException} in a {@code RuntimeException}
 * just to satisfy the signature.
 */
@FunctionalInterface
public interface Job {

    void run() throws Exception;
}
