package io.github.zeroline00.mischief.fixtures.shop;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "spring.kafka.consumer.auto-offset-reset=latest")
public class LatestOffsetFixture extends OrderFixture {
}
