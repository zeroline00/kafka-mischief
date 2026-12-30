package io.github.zeroline00.mischief;

/** Handle for the current run, injected into a {@link MischiefTest} method. */
public interface Mischief {

    Fault fault();

    /**
     * Drives the fault and waits until every record sent so far is processed and committed.
     * Call it after sending and before asserting.
     */
    void awaitSettled();
}
