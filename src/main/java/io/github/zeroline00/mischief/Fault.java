package io.github.zeroline00.mischief;

/** What goes wrong during one run of a {@link MischiefTest}. */
public enum Fault {
    /** Nothing: the baseline that the listener has to pass first. */
    NONE,
    /** The consumer dies after the listener's work, before the offset is committed. */
    CRASH_BEFORE_COMMIT,
    /** A consumer stalls mid-record, is removed from the group, and another one processes the same record. */
    REBALANCE_OVERLAP
}
