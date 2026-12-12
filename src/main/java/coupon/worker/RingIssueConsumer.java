package coupon.worker;

import coupon.infra.KafkaMessages;
import coupon.model.Events;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Component
@Profile("worker")
@ConditionalOnProperty(name = "coupon.issue-mode", havingValue = "ring", matchIfMissing = true)
final class RingIssueConsumer {
    private static final Logger log = LoggerFactory.getLogger(RingIssueConsumer.class);
    private final ConsumerFactory<String, String> factory;
    private final IssueDispatcher dispatcher;
    private final ExecutorService readers = Executors.newFixedThreadPool(2);
    private volatile boolean running;

    RingIssueConsumer(ConsumerFactory<String, String> factory, IssueDispatcher dispatcher) {
        this.factory = factory;
        this.dispatcher = dispatcher;
    }

    @PostConstruct
    void start() {
        running = true;
        for (int i = 0; i < 2; i++) {
            int id = i;
            readers.execute(() -> read(id));
        }
    }

    @PreDestroy
    void stop() throws InterruptedException {
        running = false;
        readers.shutdown();
        if (!readers.awaitTermination(8, TimeUnit.SECONDS)) readers.shutdownNow();
    }

    private void read(int id) {
        var properties = new Properties();
        properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, dispatcher.pollSize);
        while (running && !Thread.currentThread().isInterrupted()) {
            try (var consumer = factory.createConsumer(KafkaMessages.ISSUE_GROUP, "issue-ring-", String.valueOf(id), properties)) {
                var session = new Session(consumer);
                try {
                    consumer.subscribe(List.of(Events.ISSUE_REQUEST), session);
                    while (running) session.poll();
                } finally {
                    session.onPartitionsRevoked(List.copyOf(session.partitions.keySet()));
                }
            } catch (RuntimeException failure) {
                if (!running) return;
                log.warn("Rejoining issue group from committed offsets", failure);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private record Partition(OffsetWindow window, IssueDispatcher.Assignment assignment) {}

    private final class Session implements ConsumerRebalanceListener {
        private final Consumer<String, String> consumer;
        private final Map<TopicPartition, Partition> partitions = new HashMap<>();
        private long retryCommitAfter = System.nanoTime();

        Session(Consumer<String, String> consumer) {
            this.consumer = consumer;
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> assigned) {
            for (var partition : assigned) partitions.computeIfAbsent(partition, unused ->
                    new Partition(new OffsetWindow(IssueDispatcher.WINDOW_SIZE), dispatcher.new Assignment()));
            // Assignment changes during poll. Reapply flow control to retained partitions before delivery.
            updateFlowControl();
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> revoked) {
            // A prefix not yet confirmed by Kafka is safe to replay via the receipt in MySQL.
            for (var partition : revoked) {
                var old = partitions.remove(partition);
                if (old != null) old.assignment.close();
            }
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> lost) {
            onPartitionsRevoked(lost);
        }

        private void commitCompleted() {
            if (System.nanoTime() - retryCommitAfter < 0) return;
            var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
            partitions.forEach((tp, state) -> {
                var next = state.window.committable();
                if (next != null) offsets.put(tp, next);
            });
            if (offsets.isEmpty()) return;
            try {
                consumer.commitSync(offsets, Duration.ofSeconds(3));
            } catch (RebalanceInProgressException | RetriableException retry) {
                // Poll for assignment changes. Retain completed tickets until a commit is confirmed.
                retryCommitAfter = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200);
                return;
            }
            offsets.forEach((tp, next) -> partitions.get(tp).window.committed(next.offset()));
        }

        private boolean updateFlowControl() {
            boolean busy = false;
            var paused = consumer.paused();
            for (var entry : partitions.entrySet()) {
                var partition = entry.getKey();
                int free = entry.getValue().window.remaining();
                busy |= free < IssueDispatcher.WINDOW_SIZE;
                boolean canPoll = free >= dispatcher.pollSize && entry.getValue().assignment.accepting();
                if (!canPoll && !paused.contains(partition)) {
                    consumer.pause(List.of(partition));
                } else if (canPoll && paused.contains(partition)) {
                    consumer.resume(List.of(partition));
                }
            }
            return busy;
        }

        void poll() {
            commitCompleted();
            boolean busy = updateFlowControl();
            var records = consumer.poll(Duration.ofMillis(busy ? 5 : 100));
            for (var tp : records.partitions()) {
                var partition = partitions.get(tp);
                for (var record : records.records(tp)) {
                    var ticket = partition.window.append(record.offset());
                    partition.assignment.submit(record, ticket::complete);
                }
            }
        }
    }
}
