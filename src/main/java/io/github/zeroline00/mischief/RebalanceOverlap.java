package io.github.zeroline00.mischief;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.admin.RemoveMembersFromConsumerGroupOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;

import org.springframework.beans.BeanUtils;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;

/**
 * Stalls a consumer in the middle of a record, removes it from the group, lets a second consumer
 * with the same listener process the record, then lets the first one finish.
 */
final class RebalanceOverlap implements Injection {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    /** How long the second consumer may take before it is assumed to wait for the first one. */
    private static final Duration HEAD_START = Duration.ofSeconds(1);

    private final Run run;
    private final AtomicBoolean armed = new AtomicBoolean(true);
    private final CountDownLatch held = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);
    /** Threads of the listener under test, with the record each one is working on. */
    private final Map<Thread, String> working = new ConcurrentHashMap<>();
    private final Map<AbstractPlatformTransactionManager, Collection<TransactionExecutionListener>> previous =
            new LinkedHashMap<>();
    private volatile String affected = "";
    private KafkaMessageListenerContainer<Object, Object> second;

    RebalanceOverlap(Run run, Collection<AbstractPlatformTransactionManager> transactionManagers) {
        this.run = run;
        for (AbstractPlatformTransactionManager manager : transactionManagers) {
            previous.put(manager, manager.getTransactionExecutionListeners());
            manager.addListener(new TransactionExecutionListener() {
                @Override
                public void beforeCommit(TransactionExecution transaction) {
                    hold();
                }
            });
        }
    }

    @Override
    public Consumer<Object, Object> wrap(Consumer<Object, Object> consumer) {
        return Consumers.intercept(consumer, (method, args, real) -> {
            Object result = real.proceed();
            if (method.getName().equals("poll") && !((ConsumerRecords<?, ?>) result).isEmpty()) {
                working.put(Thread.currentThread(), Consumers.describe((ConsumerRecords<?, ?>) result));
                if (previous.isEmpty()) {
                    hold();   // no transaction to stall in: stall before the listener is called
                }
            }
            return result;
        });
    }

    private void hold() {
        String record = working.get(Thread.currentThread());
        if (record != null && armed.compareAndSet(true, false)) {
            affected = record;
            held.countDown();
            await(released, TIMEOUT.multipliedBy(2));
        }
    }

    @Override
    public void drive() {
        if (!await(held, TIMEOUT)) {
            return;
        }
        Run.get(run.admin().removeMembersFromConsumerGroup(run.group(),
                new RemoveMembersFromConsumerGroupOptions()).all());
        second = copyOfListener(run.factory());
        second.start();
        run.awaitAssignment(second);
        // either it finishes now, or it is blocked by the first one's database locks
        run.caughtUp(HEAD_START);
        released.countDown();
        if (!run.caughtUp(TIMEOUT)) {
            throw new AssertionError("The second consumer did not finish within " + TIMEOUT.toSeconds() + "s");
        }
        second.stop();
        run.awaitAssignment(run.container());
    }

    private KafkaMessageListenerContainer<Object, Object> copyOfListener(ConsumerFactory<Object, Object> factory) {
        ContainerProperties original = run.container().getContainerProperties();
        ContainerProperties properties = new ContainerProperties(original.getTopics());
        BeanUtils.copyProperties(original, properties);
        properties.setGroupId(run.group());
        KafkaMessageListenerContainer<Object, Object> copy = new KafkaMessageListenerContainer<>(factory, properties);
        copy.setBeanName(run.container().getListenerId() + "-second");
        if (run.container() instanceof AbstractMessageListenerContainer<?, ?> container
                && container.getCommonErrorHandler() != null) {
            copy.setCommonErrorHandler(container.getCommonErrorHandler());
        }
        return copy;
    }

    @Override
    public boolean fired() {
        return held.getCount() == 0;
    }

    @Override
    public String affected() {
        return affected;
    }

    @Override
    public void release() {
        armed.set(false);
        released.countDown();
        if (second != null) {
            second.stop();
        }
        previous.forEach(AbstractPlatformTransactionManager::setTransactionExecutionListeners);
    }

    private static boolean await(CountDownLatch latch, Duration timeout) {
        try {
            return latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }
        catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        }
    }
}
