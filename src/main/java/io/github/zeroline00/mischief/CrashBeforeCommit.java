package io.github.zeroline00.mischief;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;

/**
 * The first consumer that tries to commit a processed record dies instead: the commit never
 * reaches the broker and the listener is restarted from the last committed offset.
 */
final class CrashBeforeCommit implements Injection {

    private final Runnable restart;
    private final AtomicBoolean armed = new AtomicBoolean(true);
    private final CountDownLatch crashed = new CountDownLatch(1);
    private volatile String affected = "";

    CrashBeforeCommit(Runnable restart) {
        this.restart = restart;
    }

    @Override
    public Consumer<Object, Object> wrap(Consumer<Object, Object> consumer) {
        // per consumer: once dead, it polls nothing and commits nothing until the restart replaces it
        AtomicBoolean dead = new AtomicBoolean();
        StringBuffer polled = new StringBuffer();
        return Consumers.intercept(consumer, (method, args, real) -> {
            if (method.getName().equals("poll")) {
                if (dead.get()) {
                    Thread.sleep(20);
                    return ConsumerRecords.empty();
                }
                ConsumerRecords<?, ?> records = (ConsumerRecords<?, ?>) real.proceed();
                if (!records.isEmpty() && polled.isEmpty()) {
                    polled.append(Consumers.describe(records));
                }
                return records;
            }
            if (Consumers.isCommit(method)) {
                // a commit before any record (on assignment) is not the one to lose
                if (!polled.isEmpty() && armed.compareAndSet(true, false)) {
                    dead.set(true);
                    affected = polled.toString();
                    crashed.countDown();
                }
                if (dead.get()) {
                    return null;
                }
            }
            return real.proceed();
        });
    }

    @Override
    public void drive() {
        // no crash within the timeout: leave it, and let the caller report that it never happened
        if (await(crashed, Duration.ofSeconds(20))) {
            restart.run();
        }
    }

    @Override
    public boolean fired() {
        return crashed.getCount() == 0;
    }

    @Override
    public String affected() {
        return affected;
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
