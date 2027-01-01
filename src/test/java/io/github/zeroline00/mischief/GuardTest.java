package io.github.zeroline00.mischief;

import io.github.zeroline00.mischief.fixtures.plain.PlainFixture;
import io.github.zeroline00.mischief.fixtures.shop.AutoCommitFixture;
import io.github.zeroline00.mischief.fixtures.shop.ConcurrentFixture;
import io.github.zeroline00.mischief.fixtures.shop.InterceptorFixture;
import io.github.zeroline00.mischief.fixtures.shop.LatestOffsetFixture;
import io.github.zeroline00.mischief.fixtures.shop.LeftoverFixture;
import io.github.zeroline00.mischief.fixtures.shop.OtherBrokerFixture;
import io.github.zeroline00.mischief.fixtures.shop.Shop;
import io.github.zeroline00.mischief.fixtures.shop.Shop.Guard;
import io.github.zeroline00.mischief.fixtures.shop.SharedGroupFixture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import static org.assertj.core.api.Assertions.assertThat;

class GuardTest {

    @BeforeEach
    void unguarded() {
        Shop.guard = Guard.NONE;
    }

    @Test
    void aTestThatNeverPlaysTheFaultDoesNotPass() {
        var outcome = MischiefTestKit.run(Guard.NONE, "forgetsToWait");

        assertThat(outcome.failures()).singleElement().asString()
                .contains("CRASH_BEFORE_COMMIT never happened", "awaitSettled");
    }

    @Test
    void crashStillRedeliversWhenTheConsumerStartsFromTheLatestOffset() {
        var outcome = MischiefTestKit.run(LatestOffsetFixture.class, "crash");

        assertThat(outcome.failures()).singleElement().asString().contains("but was: 8");
    }

    @Test
    void recordsLeftByEarlierTestsAreNotProcessedAgain() {
        var outcome = MischiefTestKit.run(LeftoverFixture.class, "baseline");

        assertThat(outcome.failures()).isEmpty();
        assertThat(outcome.succeeded()).isEqualTo(1);
    }

    @Test
    void worksWithSeveralPartitionsAndListenerThreads() {
        var crash = MischiefTestKit.run(ConcurrentFixture.class, "crash");
        var overlap = MischiefTestKit.run(ConcurrentFixture.class, "overlap");

        assertThat(crash.failures()).singleElement().asString().contains("CRASH_BEFORE_COMMIT", "but was: 8");
        assertThat(overlap.failures()).singleElement().asString().contains("REBALANCE_OVERLAP", "but was: 8");
    }

    @Test
    void refusesAutoCommitBecauseThereIsNoCommitToLose() {
        var outcome = MischiefTestKit.run(AutoCommitFixture.class, "crash");

        assertThat(outcome.succeeded()).isZero();
        assertThat(outcome.failures()).allSatisfy(failure -> assertThat(failure).contains("enable.auto.commit"));
    }

    @Test
    void refusesToTouchAnyBrokerButTheEmbeddedOne() {
        var outcome = MischiefTestKit.run(OtherBrokerFixture.class, "crash");

        assertThat(outcome.succeeded()).isZero();
        assertThat(outcome.failures()).allSatisfy(failure -> assertThat(failure).contains("embedded broker"));
    }

    @Test
    void aListenerThatOpensNoTransactionSaysHowToStallIt() {
        var outcome = MischiefTestKit.run(PlainFixture.class, "stallAtTheDefaultPoint");

        assertThat(outcome.failures()).singleElement().asString()
                .contains("REBALANCE_OVERLAP never happened", "stallBeforeListener");
    }

    @Test
    void stallingBeforeTheListenerWorksWithoutATransaction() {
        var outcome = MischiefTestKit.run(PlainFixture.class, "stallBeforeTheListener");

        // the second consumer finishes first, so the check the first one then makes sees its row
        assertThat(outcome.failures()).isEmpty();
        assertThat(outcome.succeeded()).isEqualTo(2);
    }

    @Test
    void aFaultThatHappenedButWasNotWaitedForDoesNotPass() {
        var outcome = MischiefTestKit.run(Guard.NONE, "sleepsInsteadOfWaiting");

        assertThat(outcome.failures()).singleElement().asString()
                .contains("CRASH_BEFORE_COMMIT", "awaitSettled");
    }

    @Test
    void releasingAnOverlapTakesItsTransactionListenerAway() {
        var manager = new DataSourceTransactionManager();

        new RebalanceOverlap(null, java.util.List.of(manager)).release();

        assertThat(manager.getTransactionExecutionListeners()).isEmpty();
    }

    @Test
    void theSecondConsumerKeepsTheRecordInterceptor() {
        var outcome = MischiefTestKit.run(InterceptorFixture.class, "intercepted");

        assertThat(outcome.failures()).isEmpty();
    }

    @Test
    void aRunThatCannotStartLeavesTheListenerRunning() {
        var outcome = MischiefTestKit.run(SharedGroupFixture.class, "sharedGroup");

        assertThat(outcome.failures()).isNotEmpty();
        assertThat(SharedGroupFixture.underTest.isRunning()).isTrue();
    }
}
