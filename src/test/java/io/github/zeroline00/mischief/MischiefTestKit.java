package io.github.zeroline00.mischief;

import java.util.List;

import io.github.zeroline00.mischief.fixtures.shop.OrderFixture;
import io.github.zeroline00.mischief.fixtures.shop.Shop;
import org.junit.platform.testkit.engine.EngineExecutionResults;
import org.junit.platform.testkit.engine.EngineTestKit;

import static org.junit.platform.engine.discovery.DiscoverySelectors.selectMethod;

/** Runs one fixture method and reports how many runs passed and why the others failed. */
final class MischiefTestKit {

    record Outcome(long started, long succeeded, List<String> failures) {
    }

    static Outcome run(Shop.Guard guard, String method) {
        Shop.guard = guard;
        return run(OrderFixture.class, method);
    }

    static Outcome run(Class<?> fixture, String method) {
        EngineExecutionResults results = EngineTestKit.engine("junit-jupiter")
                .selectors(selectMethod(fixture.getName() + "#" + method + "(" + Mischief.class.getName() + ")"))
                .execute();
        List<String> failures = results.allEvents().failed().stream()
                .map(event -> event.getRequiredPayload(org.junit.platform.engine.TestExecutionResult.class)
                        .getThrowable().map(String::valueOf).orElse(""))
                .toList();
        return new Outcome(results.testEvents().started().count(), results.testEvents().succeeded().count(), failures);
    }
}
