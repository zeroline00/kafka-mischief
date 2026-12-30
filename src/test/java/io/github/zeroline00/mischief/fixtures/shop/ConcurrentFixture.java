package io.github.zeroline00.mischief.fixtures.shop;

import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;

@EmbeddedKafka(topics = "orders", partitions = 3, brokerProperties = "group.initial.rebalance.delay.ms=0")
@TestPropertySource(properties = "spring.kafka.listener.concurrency=3")
public class ConcurrentFixture extends OrderFixture {
}
