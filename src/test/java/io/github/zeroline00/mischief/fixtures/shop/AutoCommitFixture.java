package io.github.zeroline00.mischief.fixtures.shop;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "spring.kafka.consumer.enable-auto-commit=true")
public class AutoCommitFixture extends OrderFixture {
}
