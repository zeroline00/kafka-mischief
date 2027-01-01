package io.github.zeroline00.mischief;

/**
 * Handle for the current run. Declare it as a parameter of a {@link MischiefTest} method to receive
 * it.
 *
 * <p>Implementations are provided by this library; there is no need to write one.
 */
public interface Mischief {

    /**
     * The fault of the current run, for the rare assertion that depends on it.
     *
     * @return the fault, or {@link Fault#NONE} for the baseline run
     */
    Fault fault();

    /**
     * Plays the fault out and waits until the records sent to the listener are processed and their
     * offsets committed. Call it after sending and before asserting. A run with a fault fails if
     * this method is not called.
     *
     * <p>The fault hits once per run. Calling the method again after sending more records only waits
     * for them.
     *
     * @throws AssertionError if the fault never happened, or the listener did not catch up in time
     */
    void awaitSettled();
}
