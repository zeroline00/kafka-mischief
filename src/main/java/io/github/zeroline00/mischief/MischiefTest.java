package io.github.zeroline00.mischief;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Runs the test once without any fault and once for each fault in {@link #faults()}.
 * Needs a Spring test context with {@code @EmbeddedKafka}.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@TestTemplate
@ExtendWith(MischiefExtension.class)
public @interface MischiefTest {

    /** The {@code id} of the {@code @KafkaListener} under test. */
    String listener();

    Fault[] faults() default { Fault.CRASH_BEFORE_COMMIT, Fault.REBALANCE_OVERLAP };

    /**
     * Where {@link Fault#REBALANCE_OVERLAP} stalls the first consumer. By default, just before the
     * listener's database transaction commits, or before the listener is called if the application
     * has no transaction manager. Set this if the listener itself opens no transaction.
     */
    boolean stallBeforeListener() default false;
}
