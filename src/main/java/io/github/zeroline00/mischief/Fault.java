package io.github.zeroline00.mischief;

/**
 * What goes wrong during one run of a {@link MischiefTest}.
 *
 * <p>Both faults end in the same record reaching the listener's code a second time, but they differ
 * in whether the first attempt has finished by then.
 */
public enum Fault {
    /**
     * Nothing: the baseline. It always runs first, so that a failure under a fault can be told apart
     * from a listener or a test that does not work at all.
     */
    NONE,
    /**
     * The consumer dies after the listener's work, before the offset is committed. The listener is
     * restarted and reads the record again. The two attempts happen one after the other.
     */
    CRASH_BEFORE_COMMIT,
    /**
     * A consumer stalls mid-record, is removed from the group, and another one processes the same
     * record. Then the first one carries on. The two attempts overlap.
     */
    REBALANCE_OVERLAP
}
