package io.github.zeroline00.mischief;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Runs the annotated test method once without any fault and once for each fault in
 * {@link #faults()}. Use it instead of {@code @Test}.
 *
 * <p>The test class needs a Spring test context with {@code @EmbeddedKafka}, every consumer factory
 * bean has to point at that broker, and {@code enable.auto.commit} must not be {@code true}. The
 * method should:
 *
 * <ol>
 * <li>send records (records sent before the method starts are skipped),
 * <li>call {@link Mischief#awaitSettled()},
 * <li>assert what must hold however often a record was delivered.
 * </ol>
 *
 * <p>Data is not reset between runs; do that in a {@code @BeforeEach} method. Do not run these tests
 * in parallel with others that share the application context, because they stop and restart the
 * listener.
 *
 * @see Fault
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@TestTemplate
@ExtendWith(MischiefExtension.class)
public @interface MischiefTest {

    /**
     * The listener under test. It has to be declared with {@code topics} and has to receive single
     * records, not batches.
     *
     * @return the {@code id} of the {@code @KafkaListener}
     */
    String listener();

    /**
     * The faults to try, one run each, in addition to the run without a fault.
     *
     * @return the faults; by default all of them
     */
    Fault[] faults() default { Fault.CRASH_BEFORE_COMMIT, Fault.REBALANCE_OVERLAP };

    /**
     * Where {@link Fault#REBALANCE_OVERLAP} stalls the first consumer. By default, just before the
     * listener's database transaction commits, or before the listener is called if the application
     * has no transaction manager. Set this if the application has a transaction manager but the
     * listener opens no transaction.
     *
     * <p>Stalling before the listener only covers a stale consumer that processes late, not two
     * transactions that are open at the same time.
     *
     * @return {@code true} to stall before the listener is called
     */
    boolean stallBeforeListener() default false;
}
