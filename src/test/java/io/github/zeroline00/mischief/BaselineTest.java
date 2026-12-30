package io.github.zeroline00.mischief;

import io.github.zeroline00.mischief.fixtures.shop.Shop.Guard;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class BaselineTest {

    @Test
    void runsOnceWithoutAFaultWhenNoFaultIsAsked() {
        var outcome = MischiefTestKit.run(Guard.NONE, "baseline");

        assertThat(outcome.failures()).isEmpty();
        assertThat(outcome.succeeded()).isEqualTo(1);
    }
}
