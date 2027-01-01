package io.github.zeroline00.mischief.fixtures.shop;

import java.util.concurrent.atomic.AtomicInteger;

import io.github.zeroline00.mischief.Fault;
import io.github.zeroline00.mischief.Mischief;
import io.github.zeroline00.mischief.MischiefTest;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.listener.RecordInterceptor;

import static org.assertj.core.api.Assertions.assertThat;

/** An application with a record interceptor, which both consumers of an overlap have to use. */
@Import(InterceptorFixture.Intercepting.class)
public class InterceptorFixture extends OrderFixture {

    static final AtomicInteger SEEN = new AtomicInteger();

    @TestConfiguration
    static class Intercepting {

        @Bean
        RecordInterceptor<Object, Object> interceptor() {
            return new RecordInterceptor<>() {
                @Override
                public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record,
                        Consumer<Object, Object> consumer) {
                    SEEN.incrementAndGet();
                    return record;
                }
            };
        }
    }

    @MischiefTest(listener = "orders", faults = Fault.REBALANCE_OVERLAP)
    void intercepted(Mischief mischief) {
        SEEN.set(0);
        kafka.send("orders", "order-1");
        mischief.awaitSettled();
        if (mischief.fault() == Fault.REBALANCE_OVERLAP) {
            assertThat(SEEN.get()).as("interceptor calls").isEqualTo(2);
        }
    }
}
