package io.github.zeroline00.mischief.fixtures.shop;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "spring.kafka.consumer.bootstrap-servers=localhost:1")
public class OtherBrokerFixture extends OrderFixture {
}
