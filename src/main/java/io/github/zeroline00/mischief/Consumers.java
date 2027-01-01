package io.github.zeroline00.mischief;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;

/** Helpers for observing and altering what a Kafka consumer does. */
final class Consumers {

    /** Sees every call on a wrapped consumer and decides what really happens. */
    interface Interceptor {
        Object intercept(Method method, Object[] args, Call real) throws Throwable;
    }

    /** The call as it would have happened without the wrapper. */
    interface Call {
        Object proceed() throws Throwable;
    }

    private Consumers() {
    }

    /**
     * Wraps a consumer in a proxy. A proxy, rather than a delegating class, keeps this independent
     * of the methods that a particular kafka-clients version declares.
     */
    @SuppressWarnings("unchecked")
    static Consumer<Object, Object> intercept(Consumer<Object, Object> consumer, Interceptor interceptor) {
        InvocationHandler handler = (proxy, method, args) -> interceptor.intercept(method, args, () -> {
            try {
                return method.invoke(consumer, args);
            }
            catch (InvocationTargetException ex) {
                // the listener container must see the same exception as without the proxy
                throw ex.getCause();
            }
        });
        return (Consumer<Object, Object>) Proxy.newProxyInstance(Consumer.class.getClassLoader(),
                new Class<?>[] { Consumer.class }, handler);
    }

    /** True for the two offset commit methods, and not for look-alikes such as {@code committed}. */
    static boolean isCommit(Method method) {
        return method.getName().equals("commitSync") || method.getName().equals("commitAsync");
    }

    /** The first record of a non-empty poll, as {@code topic-partition@offset key=...}. */
    static String describe(ConsumerRecords<?, ?> records) {
        ConsumerRecord<?, ?> first = records.iterator().next();
        return first.topic() + "-" + first.partition() + "@" + first.offset()
                + (first.key() == null ? "" : " key=" + first.key());
    }
}
