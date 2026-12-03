package com.matillion.scheduler;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A {@link Clock} that starts at {@code t=0} and moves only when {@link #advance} is called
 * (C2).
 *
 * <h2>Why there is no lock in here</h2>
 * Listeners are invoked while holding <em>nothing</em>. The scheduler reads
 * {@code nanoTime()} with its own lock held, and a listener takes that same lock; if this
 * class held a lock across the listener callback, the two would be acquired in opposite
 * orders by the test thread and the dispatcher thread, which is a textbook lock-order
 * inversion deadlock. An {@link AtomicLong} plus a {@link CopyOnWriteArrayList} removes the
 * possibility rather than relying on getting the order right.
 */
public final class FakeClock implements Clock {

    private final AtomicLong nanos = new AtomicLong();
    private final List<Runnable> listeners = new CopyOnWriteArrayList<>();

    @Override
    public long nanoTime() {
        return nanos.get();
    }

    @Override
    public void addTimeListener(Runnable listener) {
        listeners.add(listener);
    }

    /** Moves time forward and lets anyone waiting on a deadline know. */
    public void advance(Duration amount) {
        if (amount.isNegative()) {
            throw new IllegalArgumentException("a monotonic clock cannot go backwards");
        }
        nanos.addAndGet(amount.toNanos());
        for (Runnable listener : listeners) {
            listener.run();
        }
    }

    public void advanceSeconds(long seconds) {
        advance(Duration.ofSeconds(seconds));
    }

    public void advanceMillis(long millis) {
        advance(Duration.ofMillis(millis));
    }

    @Override
    public String toString() {
        return "FakeClock[t=" + Duration.ofNanos(nanos.get()) + "]";
    }
}
