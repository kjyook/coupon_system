package coupon.worker;

import coupon.infra.KafkaMessages;
import coupon.model.Events;
import coupon.repository.ProcessedRecordRepository;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.OffsetMetadataTooLarge;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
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
    enum Reuse { OFF, WORK }
    enum Pause { WORK, TRACKING, MISCONFIGURED }

    private static final Logger log = LoggerFactory.getLogger(RingIssueConsumer.class);
    private final ConsumerFactory<String, String> factory;
    private final IssueDispatcher dispatcher;
    private final ProcessedRecordRepository records;
    private final int pollSize;
    private final Reuse reuse;
    private final int workLimit;
    private final int trackingLimit;
    private final ExecutorService readers = Executors.newFixedThreadPool(2);
    private volatile boolean running;

    RingIssueConsumer(ConsumerFactory<String, String> factory, IssueDispatcher dispatcher,
                      ProcessedRecordRepository records,
                      @Value("${coupon.issue-reuse:WORK}") Reuse reuse,
                      @Value("${coupon.issue-work-limit:32}") int workLimit,
                      @Value("${coupon.issue-tracking-limit:4096}") int trackingLimit) {
        this.factory = factory;
        this.dispatcher = dispatcher;
        this.records = records;
        this.pollSize = reuse == Reuse.OFF ? Math.min(dispatcher.pollSize, IssueDispatcher.WINDOW_SIZE) : dispatcher.pollSize;
        this.reuse = reuse;
        this.workLimit = reuse == Reuse.OFF ? IssueDispatcher.WINDOW_SIZE : workLimit;
        this.trackingLimit = reuse == Reuse.OFF ? IssueDispatcher.WINDOW_SIZE : trackingLimit;
        if (this.workLimit < pollSize || this.workLimit > this.trackingLimit) {
            throw new IllegalArgumentException("require poll size <= work limit <= tracking limit");
        }
    }

    @PostConstruct
    void start() {
        log.info("Issue ring reuse={} work={} tracking={} poll={}", reuse, workLimit, trackingLimit, pollSize);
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
        properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, pollSize);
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

    private final class Partition {
        final OffsetWindow window = new OffsetWindow(trackingLimit, workLimit);
        final IssueDispatcher.Assignment assignment = dispatcher.new Assignment();
        IssueCheckpoint restored;
        Pause pausedFor;
        long pausedAt;

        Pause pauseReason() {
            if (!assignment.accepting()) return Pause.MISCONFIGURED;
            if (window.remaining() < pollSize) return Pause.TRACKING;
            if (window.availableWork() < pollSize) return Pause.WORK;
            return null;
        }

        void transition(TopicPartition tp, Pause reason) {
            if (pausedFor == reason) return;
            long now = System.nanoTime();
            if (pausedFor != null) {
                log.debug("Issue partition {} paused for {} during {} us", tp, pausedFor,
                        TimeUnit.NANOSECONDS.toMicros(now - pausedAt));
            }
            pausedFor = reason;
            pausedAt = now;
        }
    }

    private final class Session implements ConsumerRebalanceListener {
        private final Consumer<String, String> consumer;
        private final Map<TopicPartition, Partition> partitions = new HashMap<>();
        private boolean checkpointsEnabled = reuse == Reuse.WORK;
        private long retryCommitAfter = System.nanoTime();

        Session(Consumer<String, String> consumer) {
            this.consumer = consumer;
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> assigned) {
            for (var tp : assigned) {
                if (partitions.containsKey(tp)) continue;
                var partition = new Partition();
                if (checkpointsEnabled) partition.restored = restore(tp);
                partitions.put(tp, partition);
            }
            // Assignment changes during poll. Reapply flow control to retained partitions before delivery.
            updateFlowControl();
        }

        private IssueCheckpoint restore(TopicPartition tp) {
            try {
                var position = consumer.committed(java.util.Set.of(tp), Duration.ofSeconds(3)).get(tp);
                var hint = IssueCheckpoint.decode(tp, position, trackingLimit);
                if (hint != null && hint.verified(tp, records)) {
                    log.info("Verified {} completed issues for {} at offset {}", hint.size(), tp, position.offset());
                    return hint;
                }
            } catch (RetriableException | org.springframework.dao.DataAccessException unavailable) {
                log.warn("Replaying {} without a checkpoint", tp, unavailable);
            }
            return null;
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> revoked) {
            // A prefix not yet confirmed by Kafka is safe to replay via the receipt in MySQL.
            for (var partition : revoked) {
                var old = partitions.remove(partition);
                if (old != null) {
                    old.assignment.close();
                    old.transition(partition, null);
                }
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
                var next = checkpointsEnabled ? state.window.checkpoint(tp, System.nanoTime())
                        : state.window.committable();
                if (next != null) offsets.put(tp, next);
            });
            if (offsets.isEmpty()) return;
            try {
                consumer.commitSync(offsets, Duration.ofSeconds(3));
            } catch (OffsetMetadataTooLarge rejected) {
                if (!checkpointsEnabled) throw rejected;
                checkpointsEnabled = false;
                log.warn("Broker rejected issue checkpoint, reverting to prefix commits", rejected);
                return;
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
                var state = entry.getValue();
                busy |= state.window.tracked() > 0;
                Pause reason = state.pauseReason();
                state.transition(partition, reason);
                if (reason != null && !paused.contains(partition)) {
                    consumer.pause(List.of(partition));
                } else if (reason == null && paused.contains(partition)) {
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
                    if (partition.restored != null && partition.restored.contains(record.offset())
                            && partition.assignment.accepting()) {
                        ticket.complete();
                        continue;
                    }
                    partition.assignment.submit(record, ticket::complete);
                }
            }
        }
    }
}
