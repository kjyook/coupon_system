package coupon.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import coupon.infra.CampaignCache;
import coupon.infra.KafkaMessages;
import coupon.model.Events;
import coupon.service.IssueDecisionService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.ConsumerFactory;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.*;

class RingIssueConsumerTest {
    private static final TopicPartition TP = new TopicPartition(Events.ISSUE_REQUEST, 1);

    private static ConsumerRecord<String, String> message(long offset) {
        String json = """
                {"couponId":7,"userId":%d,"requestId":"r%d"}
                """.formatted(offset, offset);
        return new ConsumerRecord<>(TP.topic(), TP.partition(), offset, 123456789,
                TimestampType.LOG_APPEND_TIME, 1, json.length(), "7", json, new RecordHeaders(), Optional.empty());
    }

    @Test void lostAssignmentDiscardsItsQueueAndCommitRequiresConfirmation() throws InterruptedException {
        var firstStarted = new CountDownLatch(1);
        var firstFinished = new CountDownLatch(1);
        var replacementStarted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var stillPolling = new CountDownLatch(10);
        var confirmed = new CountDownLatch(1);
        var resumed = new CountDownLatch(1);
        var attempts = new CopyOnWriteArrayList<Long>();
        var calls = new CopyOnWriteArrayList<Long>();
        var owners = new AtomicInteger();
        var decisions = new IssueDecisionService(null, null, null, null, null, null) {
            @Override public CampaignCache.Reason decide(List<IssueDecisionService.Entry> batch) {
                var source = batch.get(0).source();
                calls.add(source.offset());
                if (source.offset() == 100) {
                    if (owners.incrementAndGet() == 1) {
                        firstStarted.countDown();
                        await(replacementStarted);
                        firstFinished.countDown();
                    } else {
                        replacementStarted.countDown();
                        await(release);
                    }
                }
                return null;
            }
        };
        var kafka = new MockConsumer<String, String>(OffsetResetStrategy.EARLIEST) {
            ConsumerRebalanceListener listener;
            int generation;

            @Override public void subscribe(Collection<String> topics, ConsumerRebalanceListener listener) {
                this.listener = listener;
                assign(List.of(TP));
            }

            @Override public ConsumerRecords<String, String> poll(Duration timeout) {
                LockSupport.parkNanos(1_000_000);
                if (generation == 0 || (generation == 1 && firstStarted.getCount() == 0)) {
                    if (generation++ == 1) listener.onPartitionsLost(List.of(TP));
                    listener.onPartitionsAssigned(List.of(TP));
                    return new ConsumerRecords<>(Map.of(TP, List.of(message(100), message(101))));
                }
                if (firstFinished.getCount() == 0 && paused().contains(TP)) stillPolling.countDown();
                if (confirmed.getCount() == 0 && !paused().contains(TP)) resumed.countDown();
                return ConsumerRecords.empty();
            }

            @Override public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
                attempts.add(offsets.get(TP).offset());
                if (attempts.size() == 1) throw new TimeoutException("failed before writing");
                super.commitSync(offsets);
                if (attempts.size() == 2) throw new TimeoutException("lost broker reply");
                confirmed.countDown();
            }
        };
        var factory = new ConsumerFactory<String, String>() {
            @Override public Consumer<String, String> createConsumer(String group, String prefix, String id, Properties p) {
                if ("0".equals(id)) return kafka;
                return new MockConsumer<>(OffsetResetStrategy.EARLIEST) {
                    @Override public ConsumerRecords<String, String> poll(Duration timeout) {
                        LockSupport.parkNanos(5_000_000);
                        return ConsumerRecords.empty();
                    }
                };
            }
            @Override public boolean isAutoCommit() { return false; }
        };
        var dispatcher = new IssueDispatcher(new KafkaMessages(new ObjectMapper(), null), decisions, null, "ring", 2, 1);
        // Two records occupy the entire poll budget even when the first callback has fired.
        var consumer = new RingIssueConsumer(factory, dispatcher, null, RingIssueConsumer.Reuse.WORK, 2, 3);
        try {
            consumer.start();
            assertTrue(stillPolling.await(5, TimeUnit.SECONDS));
            assertTrue(attempts.isEmpty());
            assertEquals(List.of(100L, 100L), calls);
            release.countDown();
            assertTrue(resumed.await(5, TimeUnit.SECONDS));
            assertEquals(List.of(100L, 100L, 101L), calls);
            // The first attempt can race the completion of offset 101.
            assertEquals(3, attempts.size());
            assertTrue(attempts.get(0) == 101L || attempts.get(0) == 102L);
            assertEquals(List.of(102L, 102L), attempts.subList(1, 3));
        } finally {
            release.countDown();
            consumer.stop();
            dispatcher.stop();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(8, TimeUnit.SECONDS)) throw new IllegalStateException("callback timeout");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }
}
