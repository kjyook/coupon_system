package coupon.worker;

import coupon.infra.CampaignCache;
import coupon.infra.KafkaMessages;
import coupon.model.Events;
import coupon.service.CouponRecoveryService;
import coupon.service.IssueDecisionService;
import coupon.service.IssueDecisionService.Entry;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Component
@Profile("worker")
final class IssueDispatcher {
    static final int WINDOW_SIZE = 4;
    final int pollSize;
    private static final Logger log = LoggerFactory.getLogger(IssueDispatcher.class);
    private final ScheduledThreadPoolExecutor pool = new ScheduledThreadPoolExecutor(4);
    private final KafkaMessages messages;
    private final IssueDecisionService decisions;
    private final CampaignCache cache;
    private final int batchSize;

    IssueDispatcher(KafkaMessages messages, IssueDecisionService decisions, CampaignCache cache,
                    @Value("${coupon.issue-mode:ring}") String mode,
                    @Value("${coupon.issue-poll-size:16}") int pollSize,
                    @Value("${coupon.issue-batch-size:32}") int batchSize) {
        if (!"ring".equals(mode) && !"spring".equals(mode)) {
            throw new IllegalArgumentException("coupon.issue-mode must be ring or spring");
        }
        if (pollSize < 1 || pollSize > 32 || batchSize < 1 || batchSize > IssueDecisionService.MAX_BATCH) {
            throw new IllegalArgumentException("poll and batch sizes must be 1 to 32");
        }
        this.batchSize = batchSize;
        this.pollSize = pollSize;
        this.messages = messages;
        this.decisions = decisions;
        this.cache = cache;
        pool.setRemoveOnCancelPolicy(true);
        pool.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    @PreDestroy
    void stop() {
        pool.shutdownNow();
    }

    private record Work(Events.Issue request, Events.Message source, Runnable completed) {}

    private static final class Lane {
        final ArrayDeque<Work> queue = new ArrayDeque<>();
        final ArrayDeque<Integer> segments = new ArrayDeque<>();
        int failures;
        boolean isolating;
        String lastError;
        ScheduledFuture<?> scheduled;
    }

    // Each assignment gets a new scope. Revoking it drops queued work and detaches late callbacks.
    final class Assignment implements AutoCloseable {
        private final Map<Long, Lane> lanes = new HashMap<>();
        private boolean closed;
        private boolean misconfigured;

        boolean accepting() {
            // Written and read by the owning Kafka thread.
            return !misconfigured;
        }

        synchronized void submit(ConsumerRecord<String, String> record, Runnable completed) {
            if (closed) throw new IllegalStateException("partition already revoked");
            if (misconfigured) return;
            if (record.timestampType() != TimestampType.LOG_APPEND_TIME) {
                // Every record of this topic has the same fault. Setting applicants aside would hide it.
                misconfigured = true;
                log.error("Topic {} must use LogAppendTime; holding partition {} at offset {}",
                        record.topic(), record.partition(), record.offset());
                return;
            }
            Events.Issue request;
            try {
                request = decode(record);
            } catch (IllegalArgumentException invalid) {
                log.error("Unreadable issue at partition {} offset {}; keeping the original and moving on",
                        record.partition(), record.offset(), invalid);
                skip(new Events.Message(record.topic(), record.partition(), record.offset(),
                        record.key(), record.value(), record.timestamp()), CouponRecoveryService.reason(invalid), completed);
                return;
            }
            // The decision transaction needs source coordinates and time. Do not retain the JSON.
            var source = new Events.Message(record.topic(), record.partition(), record.offset(),
                    record.key(), null, record.timestamp());
            var lane = lanes.computeIfAbsent(request.couponId(), ignored -> new Lane());
            lane.queue.addLast(new Work(request, source, completed));
            if (lane.queue.size() == 1) schedule(lane, 0);
        }

        // Outside every lane: no coupon can be trusted. The offset stays open until the original is stored.
        private void skip(Events.Message source, String error, Runnable completed) {
            pool.execute(() -> {
                synchronized (this) {
                    if (closed) return;
                }
                try {
                    decisions.skipUnreadable(source, error);
                    synchronized (this) {
                        if (!closed) completed.run();
                    }
                } catch (RuntimeException failure) {
                    log.warn("Unable to keep unreadable issue at partition {} offset {}, retrying in 2 seconds",
                            source.partition(), source.offset(), failure);
                    pool.schedule(() -> skip(source, error, completed), 2, TimeUnit.SECONDS);
                }
            });
        }

        private void schedule(Lane lane, int delaySeconds) {
            lane.scheduled = pool.schedule(() -> run(lane), delaySeconds, TimeUnit.SECONDS);
        }

        private void run(Lane lane) {
            List<Work> batch;
            synchronized (this) {
                if (closed) return;
                if (lane.segments.isEmpty()) lane.segments.add(Math.min(batchSize, lane.queue.size()));
                batch = lane.queue.stream().limit(lane.segments.getFirst()).toList();
            }
            CampaignCache.Reason closure;
            try {
                closure = lane.isolating ? isolate(lane, batch.get(0))
                        : decisions.decide(batch.stream().map(w -> new Entry(w.request(), w.source())).toList());
            } catch (RuntimeException failure) {
                retry(lane, failure);
                return;
            }
            if (closure != null) {
                try {
                    cache.markClosed(batch.get(0).request().couponId(), closure);
                } catch (RuntimeException failure) {
                    log.warn("Unable to refresh closed campaign hint after commit", failure);
                }
            }
            synchronized (this) {
                if (closed) return;
                try {
                    for (var work : batch) work.completed().run();
                } catch (RuntimeException failure) {
                    log.warn("Acknowledgment failed after commit. Replaying the same receipts.", failure);
                    schedule(lane, 2);
                    return;
                }
                lane.segments.removeFirst();
                lane.failures = 0;
                lane.isolating = false;
                for (int i = 0; i < batch.size(); i++) lane.queue.removeFirst();
                if (lane.queue.isEmpty()) lanes.remove(batch.get(0).request().couponId());
                else schedule(lane, 0);
            }
        }

        // Only the lane's single scheduled task reads or writes the isolation state.
        private CampaignCache.Reason isolate(Lane lane, Work work) {
            var source = work.source();
            var stored = new Events.Message(source.topic(), source.partition(), source.offset(),
                    source.key(), messages.write(work.request()), source.acceptedMs());
            var closure = decisions.isolate(new Entry(work.request(), stored), lane.lastError);
            log.error("Issue set aside: coupon {} partition {} offset {}: {}",
                    work.request().couponId(), source.partition(), source.offset(), lane.lastError);
            return closure;
        }

        private synchronized void retry(Lane lane, RuntimeException failure) {
            if (closed) return;
            if (lane.isolating) {
                // Nothing was stored. Hold the lane and start over, so nobody passes an unknown winner.
                lane.isolating = false;
                lane.failures = 0;
                log.error("Unable to set the first issue of the lane aside. Holding the lane.", failure);
                schedule(lane, 2);
                return;
            }
            int count = lane.segments.getFirst();
            var first = lane.queue.getFirst();
            boolean unavailable = databaseUnavailable(failure);
            if (unavailable) lane.failures = 0;
            if (!unavailable && ++lane.failures >= 3 && count > 1) {
                // Always settle the left half before the right. Never bypass an unknown winner.
                lane.segments.removeFirst();
                lane.segments.addFirst(count - count / 2);
                lane.segments.addFirst(count / 2);
                lane.failures = 0;
                log.warn("Splitting {} requests starting at offset {}", count, first.source().offset(), failure);
                schedule(lane, 0);
                return;
            }
            if (lane.failures >= 3) {
                lane.isolating = true;
                lane.lastError = CouponRecoveryService.reason(failure);
                schedule(lane, 0);
                return;
            }
            log.warn("Retrying {} issue requests at partition {} offset {} in 2 seconds",
                    count, first.source().partition(), first.source().offset(), failure);
            schedule(lane, 2);
        }

        @Override
        public synchronized void close() {
            closed = true;
            for (var lane : lanes.values()) {
                lane.scheduled.cancel(false);
                lane.queue.clear();
            }
            lanes.clear();
        }
    }

    static boolean databaseUnavailable(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof org.springframework.transaction.CannotCreateTransactionException
                    || cause instanceof org.springframework.dao.DataAccessResourceFailureException
                    || cause instanceof org.springframework.dao.TransientDataAccessException
                    || cause instanceof java.sql.SQLNonTransientConnectionException
                    || cause instanceof java.sql.SQLTransientConnectionException
                    || cause instanceof SQLException sql && sql.getSQLState() != null
                    && sql.getSQLState().startsWith("08")) return true;
        }
        return false;
    }

    private Events.Issue decode(ConsumerRecord<String, String> record) {
        var request = messages.read(record.value(), Events.Issue.class);
        if (request == null || request.couponId() <= 0 || request.userId() <= 0
                || !Events.validRequestId(request.requestId())
                || !Long.toString(request.couponId()).equals(record.key())) {
            throw new IllegalArgumentException("발급 요청 내용 또는 키 불일치");
        }
        return request;
    }
}
