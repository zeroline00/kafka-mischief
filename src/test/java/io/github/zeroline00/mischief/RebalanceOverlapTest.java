package io.github.zeroline00.mischief;

import io.github.zeroline00.mischief.fixtures.shop.Shop.Guard;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RebalanceOverlapTest {

    @Test
    void aListenerWithoutDuplicateProtectionFailsAndTheFailureNamesTheRecord() {
        var outcome = MischiefTestKit.run(Guard.NONE, "overlap");

        assertThat(outcome.started()).isEqualTo(2);
        assertThat(outcome.succeeded()).as("only the run without a fault").isEqualTo(1);
        assertThat(outcome.failures()).singleElement().asString()
                .contains("REBALANCE_OVERLAP", "orders-0@", "expected: 9", "but was: 8");
    }

    @Test
    void checkingBeforeActingFailsWhenTwoConsumersOverlap() {
        var outcome = MischiefTestKit.run(Guard.CHECK_THEN_ACT, "overlap");

        assertThat(outcome.failures()).singleElement().asString()
                .contains("REBALANCE_OVERLAP", "expected: 9", "but was: 8");
    }

    @Test
    void aUniqueKeySurvivesTheOverlap() {
        var outcome = MischiefTestKit.run(Guard.UNIQUE_KEY, "overlap");

        assertThat(outcome.failures()).isEmpty();
        assertThat(outcome.succeeded()).isEqualTo(2);
    }
}
