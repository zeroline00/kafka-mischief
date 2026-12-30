package io.github.zeroline00.mischief;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;

final class Consumers {

    interface Interceptor {
        Object intercept(Method method, Object[] args, Call real) throws Throwable;
    }

    interface Call {
        Object proceed() throws Throwable;
    }

    private Consumers() {
    }

    @SuppressWarnings("unchecked")
    static Consumer<Object, Object> intercept(Consumer<Object, Object> consumer, Interceptor interceptor) {
        InvocationHandler handler = (proxy, method, args) -> interceptor.intercept(method, args, () -> {
            try {
                return method.invoke(consumer, args);
            }
            catch (InvocationTargetException ex) {
                throw ex.getCause();
            }
        });
        return (Consumer<Object, Object>) Proxy.newProxyInstance(Consumer.class.getClassLoader(),
                new Class<?>[] { Consumer.class }, handler);
    }

    static boolean isCommit(Method method) {
        return method.getName().equals("commitSync") || method.getName().equals("commitAsync");
    }

    static String describe(ConsumerRecords<?, ?> records) {
        ConsumerRecord<?, ?> first = records.iterator().next();
        return first.topic() + "-" + first.partition() + "@" + first.offset()
                + (first.key() == null ? "" : " key=" + first.key());
    }
}
