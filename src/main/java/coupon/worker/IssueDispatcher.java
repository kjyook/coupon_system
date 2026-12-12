package coupon.worker;

import coupon.infra.CampaignCache;
import coupon.infra.KafkaMessages;
import coupon.model.Events;
import coupon.service.IssueDecisionService;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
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

    IssueDispatcher(KafkaMessages messages, IssueDecisionService decisions, CampaignCache cache,
                    @Value("${coupon.issue-mode:ring}") String mode,
                    @Value("${coupon.issue-poll-size:2}") int pollSize) {
        if (!"ring".equals(mode) && !"spring".equals(mode)) {
            throw new IllegalArgumentException("coupon.issue-mode must be ring or spring");
        }
        if (pollSize < 1 || pollSize > WINDOW_SIZE) throw new IllegalArgumentException("issue poll size must be 1 to 4");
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
        ScheduledFuture<?> scheduled;
    }

    // Each assignment gets a new scope. Revoking it drops queued work and detaches late callbacks.
    final class Assignment implements AutoCloseable {
        private final Map<Long, Lane> lanes = new HashMap<>();
        private boolean closed;
        private boolean invalidRecord;

        boolean accepting() {
            // Written and read by the owning Kafka thread.
            return !invalidRecord;
        }

        synchronized void submit(ConsumerRecord<String, String> record, Runnable completed) {
            if (closed) throw new IllegalStateException("partition already revoked");
            if (invalidRecord) return;
            Events.Issue request;
            try {
                request = decode(record);
            } catch (IllegalArgumentException invalid) {
                // Preserve the bad offset for replay. Let valid earlier receipts finish and commit.
                invalidRecord = true;
                log.error("Invalid issue at partition {} offset {}; holding this partition",
                        record.partition(), record.offset(), invalid);
                return;
            }
            // The decision transaction needs source coordinates and time. Do not retain the JSON.
            var source = new Events.Message(record.topic(), record.partition(), record.offset(),
                    record.key(), null, record.timestamp());
            var lane = lanes.computeIfAbsent(request.couponId(), ignored -> new Lane());
            lane.queue.addLast(new Work(request, source, completed));
            if (lane.queue.size() == 1) schedule(lane, 0);
        }

        private void schedule(Lane lane, int delaySeconds) {
            lane.scheduled = pool.schedule(() -> run(lane), delaySeconds, TimeUnit.SECONDS);
        }

        private void run(Lane lane) {
            Work work;
            synchronized (this) {
                if (closed) return;
                work = lane.queue.getFirst();
            }
            try {
                var closure = decisions.decide(work.request(), work.source());
                if (closure != null) cache.markClosed(work.request().couponId(), closure);
                synchronized (this) {
                    if (closed) return;
                    work.completed().run();
                    lane.queue.removeFirst();
                    if (lane.queue.isEmpty()) lanes.remove(work.request().couponId());
                    else schedule(lane, 0);
                }
            } catch (RuntimeException failure) {
                synchronized (this) {
                    if (closed) return;
                    log.warn("Retrying issue partition {} offset {} in 2 seconds",
                            work.source().partition(), work.source().offset(), failure);
                    schedule(lane, 2);
                }
            }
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

    private Events.Issue decode(ConsumerRecord<String, String> record) {
        var request = messages.read(record.value(), Events.Issue.class);
        if (request == null || request.couponId() <= 0 || request.userId() <= 0
                || !Events.validRequestId(request.requestId())
                || !Long.toString(request.couponId()).equals(record.key())
                || record.timestampType() != TimestampType.LOG_APPEND_TIME) {
            throw new IllegalArgumentException("발급 요청 키 또는 Kafka 기록 시각 불일치");
        }
        return request;
    }
}
