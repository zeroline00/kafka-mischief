package io.github.zeroline00.mischief;

import org.apache.kafka.clients.consumer.Consumer;

/** One way of going wrong. */
interface Injection {

    /** Wraps a consumer of the listener under test. */
    Consumer<Object, Object> wrap(Consumer<Object, Object> consumer);

    /** Plays the fault out. Returns once the listener is running again. */
    void drive();

    boolean fired();

    /** The record the fault hit, for failure messages. */
    String affected();

    /** Releases anything still held. Safe to call more than once. */
    default void release() {
    }
}
