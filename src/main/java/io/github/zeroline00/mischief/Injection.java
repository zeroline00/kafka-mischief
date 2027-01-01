package io.github.zeroline00.mischief;

import org.apache.kafka.clients.consumer.Consumer;

/**
 * One way of going wrong. An instance serves a single run: it wraps the consumers while the listener
 * starts, {@link #drive()} plays the fault out, and {@link #release()} cleans up.
 */
interface Injection {

    /** Wraps a consumer of the listener under test. */
    Consumer<Object, Object> wrap(Consumer<Object, Object> consumer);

    /** Plays the fault out. Returns once the listener is running again. */
    void drive();

    /** Whether the fault has hit a record. */
    boolean fired();

    /** The record the fault hit, for failure messages. */
    String affected();

    /** Releases anything still held. Safe to call more than once. */
    default void release() {
    }
}
