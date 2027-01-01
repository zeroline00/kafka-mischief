/**
 * Tests for the two moments at which a Kafka listener that changes data tends to go wrong: the
 * consumer dying before it commits its offset, and a rebalance that makes two consumers work on the
 * same record at once.
 *
 * <p>Annotate a test method of a Spring test that uses {@code @EmbeddedKafka} with
 * {@link io.github.zeroline00.mischief.MischiefTest}:
 *
 * <pre>{@code
 * @MischiefTest(listener = "orders")
 * void stockDropsOnce(Mischief mischief) {
 *     kafka.send("orders", "order-1");
 *     mischief.awaitSettled();
 *     assertThat(stock()).isEqualTo(9);
 * }
 * }</pre>
 *
 * <p>The listener itself is not changed. The faults are injected from outside, by wrapping its
 * consumers and listening to its transaction managers.
 */
package io.github.zeroline00.mischief;
