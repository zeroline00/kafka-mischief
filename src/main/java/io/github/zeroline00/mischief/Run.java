package io.github.zeroline00.mischief;

import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.ConsumerPostProcessor;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;

/** Puts the listener container under one fault and restores it afterwards. */
final class Run {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    /** How long the group has to stay at the end of the topics before it counts as settled. */
    private static final Duration QUIET = Duration.ofMillis(300);

    private final Fault fault;
    private final MessageListenerContainer container;
    private final Admin admin;
    private final String group;
    private final List<ConsumerFactory<Object, Object>> factories;
    private final Map<ConsumerFactory<Object, Object>, ConsumerPostProcessor<Object, Object>> wrappers =
            new LinkedHashMap<>();
    private final Injection injection;
    /** The listener has been stopped by this run, so {@link #close()} may have to start it. */
    private boolean stopped;
    /** {@link #start()} got all the way through. */
    private boolean started;
    private boolean driven;
    /** True only while this class is starting the listener under test. */
    private boolean wrapping;
    /** The factory that created the listener's consumers; known once the listener has started. */
    private ConsumerFactory<Object, Object> factory;
    private int concurrency;
    private List<TopicPartition> partitions;
    private Map<TopicPartition, Long> startOffsets;

    /**
     * Looks up the listener and refuses setups that are unsafe or cannot be tested. Nothing is
     * changed on the broker or the listener until {@link #start()}.
     */
    Run(ApplicationContext context, String listener, Fault fault, boolean stallBeforeListener) {
        this.fault = fault;
        // only an embedded broker: this changes group offsets and removes group members
        if (context.getBeanNamesForType(EmbeddedKafkaBroker.class).length == 0) {
            throw new IllegalStateException("@MischiefTest only runs against @EmbeddedKafka");
        }
        this.container = context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer(listener);
        if (container == null) {
            throw new IllegalArgumentException("No @KafkaListener with id '" + listener + "'");
        }
        this.group = container.getGroupId();
        String brokers = context.getBean(EmbeddedKafkaBroker.class).getBrokersAsString();
        this.factories = consumerFactories(context);
        factories.forEach(consumers -> check(consumers, brokers));
        this.admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers));
        this.injection = switch (fault) {
            case NONE -> null;
            case CRASH_BEFORE_COMMIT -> new CrashBeforeCommit(this::restart);
            case REBALANCE_OVERLAP -> new RebalanceOverlap(this, stallBeforeListener ? List.of()
                    : context.getBeansOfType(AbstractPlatformTransactionManager.class).values());
        };
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static List<ConsumerFactory<Object, Object>> consumerFactories(ApplicationContext context) {
        return (List) List.copyOf(context.getBeansOfType(ConsumerFactory.class).values());
    }

    /** Rejects a consumer factory that points elsewhere or commits offsets by itself. */
    private static void check(ConsumerFactory<Object, Object> consumers, String embedded) {
        Map<String, Object> config = consumers.getConfigurationProperties();
        Object servers = config.get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG);
        List<?> addresses = servers instanceof List<?> list ? list
                : Arrays.asList(String.valueOf(servers).split(","));
        List<String> known = Arrays.asList(embedded.split(","));
        if (!addresses.stream().allMatch(address -> known.contains(String.valueOf(address).trim()))) {
            throw new IllegalStateException("@MischiefTest only runs against the embedded broker (" + embedded
                    + "), but a consumer factory points at " + addresses);
        }
        if (Boolean.parseBoolean(String.valueOf(config.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG)))) {
            throw new IllegalStateException("@MischiefTest needs enable.auto.commit=false (the Spring default): "
                    + "with auto commit there is no commit to lose");
        }
    }

    /** Restarts the listener at the end of its topics, so that each run only sees its own records. */
    void start() {
        String[] topics = container.getContainerProperties().getTopics();
        if (topics == null || topics.length == 0) {
            throw new IllegalStateException("@MischiefTest needs a listener declared with 'topics'");
        }
        Map<String, TopicDescription> described = get(admin.describeTopics(Arrays.asList(topics)).allTopicNames());
        partitions = described.values().stream()
                .flatMap(topic -> topic.partitions().stream()
                        .map(partition -> new TopicPartition(topic.name(), partition.partition())))
                .toList();
        container.stop();
        stopped = true;
        startOffsets = endOffsets();
        get(admin.alterConsumerGroupOffsets(group, startOffsets.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> new OffsetAndMetadata(e.getValue())))).all());
        if (injection != null) {
            installWrappers();
        }
        // one consumer thread while the fault plays out, so that the second consumer gets the record
        if (fault == Fault.REBALANCE_OVERLAP
                && container instanceof ConcurrentMessageListenerContainer<?, ?> concurrent) {
            concurrency = concurrent.getConcurrency();
            concurrent.setConcurrency(1);
        }
        startContainer();
        started = true;
    }

    /**
     * Wraps only the consumers that are created while this thread starts the listener, so that
     * other listeners of the application are left alone.
     */
    private void installWrappers() {
        Thread starter = Thread.currentThread();
        for (ConsumerFactory<Object, Object> factory : factories) {
            ConsumerPostProcessor<Object, Object> wrapper = consumer -> {
                if (!wrapping || Thread.currentThread() != starter) {
                    return consumer;
                }
                this.factory = factory;
                return injection.wrap(consumer);
            };
            factory.addPostProcessor(wrapper);
            wrappers.put(factory, wrapper);
        }
    }

    private void restart() {
        container.stop();
        startContainer();
    }

    /** True if there was nothing to do, or the fault was both played out and hit a record. */
    boolean fired() {
        return injection == null || driven && injection.fired();
    }

    String affected() {
        return injection == null ? "" : injection.affected();
    }

    /** See {@link Mischief#awaitSettled()}. */
    void awaitSettled() {
        if (injection != null && !driven) {
            driven = true;
            injection.drive();
            if (!injection.fired()) {
                throw new AssertionError(fault + " never happened: was anything sent to the listener?"
                        + (fault == Fault.REBALANCE_OVERLAP
                                ? " If the listener opens no transaction, set stallBeforeListener = true." : ""));
            }
        }
        if (!caughtUp(TIMEOUT)) {
            throw new AssertionError("The listener did not process and commit every record within "
                    + TIMEOUT.toSeconds() + "s");
        }
    }

    /** Removes the fault and leaves the listener running, also after a failed {@link #start()}. */
    void close() {
        try {
            if (injection != null) {
                injection.release();
                wrappers.forEach(ConsumerFactory::removePostProcessor);
            }
            // without a fault, a listener that started properly can simply keep running
            if (stopped && (injection != null || !started)) {
                container.stop();
                if (concurrency > 0
                        && container instanceof ConcurrentMessageListenerContainer<?, ?> concurrent) {
                    concurrent.setConcurrency(concurrency);
                }
                if (started) {
                    startContainer();
                }
                else {
                    // the start failed: do not wait for an assignment that may never come
                    container.start();
                }
            }
        }
        finally {
            admin.close();
        }
    }

    private void startContainer() {
        wrapping = true;
        try {
            container.start();
        }
        finally {
            wrapping = false;
        }
        awaitAssignment(container);
    }

    /** Blocks until the container has all partitions of the listener's topics. */
    void awaitAssignment(MessageListenerContainer target) {
        ContainerTestUtils.waitForAssignment(target, partitions.size());
    }

    Admin admin() {
        return admin;
    }

    String group() {
        return group;
    }

    MessageListenerContainer container() {
        return container;
    }

    ConsumerFactory<Object, Object> factory() {
        return factory;
    }

    /** True once something was sent and the group has stayed at the end of the topics for a moment. */
    boolean caughtUp(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        long quietSince = 0;
        Map<TopicPartition, Long> seen = null;
        while (System.nanoTime() < deadline) {
            Map<TopicPartition, Long> end = endOffsets();
            if (!end.equals(startOffsets) && end.equals(seen) && committedAll(end)) {
                if (quietSince == 0) {
                    quietSince = System.nanoTime();
                }
                if (System.nanoTime() - quietSince >= QUIET.toNanos()) {
                    return true;
                }
            }
            else {
                quietSince = 0;
            }
            seen = end;
            sleep(Duration.ofMillis(20));
        }
        return false;
    }

    /** True if the group's committed offset has reached the given end of every partition. */
    private boolean committedAll(Map<TopicPartition, Long> end) {
        Map<TopicPartition, OffsetAndMetadata> committed =
                get(admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata());
        return end.entrySet().stream().allMatch(e -> {
            OffsetAndMetadata offset = committed.get(e.getKey());
            return offset != null && offset.offset() >= e.getValue();
        });
    }

    private Map<TopicPartition, Long> endOffsets() {
        Map<TopicPartition, OffsetSpec> latest = new LinkedHashMap<>();
        partitions.forEach(partition -> latest.put(partition, OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> offsets = get(admin.listOffsets(latest).all());
        return offsets.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    /** Waits for an admin call, turning checked exceptions into unchecked ones. */
    static <T> T get(org.apache.kafka.common.KafkaFuture<T> future) {
        try {
            return future.get();
        }
        catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        }
        catch (ExecutionException ex) {
            throw new IllegalStateException(ex.getCause());
        }
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        }
        catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        }
    }
}
