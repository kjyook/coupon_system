package coupon.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import coupon.infra.CampaignCache;
import coupon.infra.KafkaMessages;
import coupon.model.Events;
import coupon.service.IssueDecisionService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.*;

class IssueBatchTest {
    @Test void eachLaneTakesOnlyItsWaitingPrefixAndNeverWaitsForAFullBatch() throws InterruptedException {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var other = new CountDownLatch(1);
        var done = new CountDownLatch(33);
        var batches = new CopyOnWriteArrayList<List<Long>>();
        var service = new IssueDecisionService(null, null, null, null, null, null) {
            @Override public CampaignCache.Reason decide(List<Entry> batch) {
                if (batch.get(0).request().couponId() == 2) return null;
                batches.add(batch.stream().map(row -> row.source().offset()).toList());
                if (batches.size() == 1) {
                    started.countDown();
                    try {
                        if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("unreleased A");
                    } catch (InterruptedException stopped) {
                        throw new AssertionError(stopped);
                    }
                }
                return null;
            }
        };
        var dispatcher = new IssueDispatcher(new KafkaMessages(new ObjectMapper(), null), service, null, "ring", 16, 32);
        try (var assignment = dispatcher.new Assignment()) {
            // Enqueue the same way the poll thread does, before the scheduler can acquire this monitor.
            synchronized (assignment) {
                for (int i = 1; i <= 33; i++) assignment.submit(message(1, i), done::countDown);
            }
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assignment.submit(message(2, 34), other::countDown);
            assertTrue(other.await(5, TimeUnit.SECONDS));
            assertEquals(33, done.getCount());
            assertEquals(List.of(LongStream.rangeClosed(1, 32).boxed().toList()), batches);
            release.countDown();
            assertTrue(done.await(5, TimeUnit.SECONDS));
            assertEquals(List.of(33L), batches.get(1));
        } finally {
            release.countDown();
            dispatcher.stop();
        }
    }

    @Test void rejectMixedOrReorderedBatchesBeforeAccessingTheDatabase() {
        var service = new IssueDecisionService(null, null, null, null, null, null);
        var first = entry(1, 10);
        assertThrows(IllegalArgumentException.class, () -> service.decide(List.of()));
        assertThrows(IllegalArgumentException.class, () -> service.decide(List.of(first, entry(2, 11))));
        assertThrows(IllegalArgumentException.class, () -> service.decide(List.of(first, entry(1, 9))));
        assertThrows(IllegalArgumentException.class, () -> service.decide(List.of(first, first)));
    }

    @Test void lostConnectionsAndBadRowsNeedDifferentRecovery() {
        assertTrue(IssueDispatcher.databaseUnavailable(new RuntimeException(new SQLException("disconnect", "08S01"))));
        assertFalse(IssueDispatcher.databaseUnavailable(new RuntimeException(new SQLException("invalid row", "23000"))));
    }

    private IssueDecisionService.Entry entry(long coupon, long offset) {
        return new IssueDecisionService.Entry(new Events.Issue(coupon, offset, "request"),
                new Events.Message(Events.ISSUE_REQUEST, 1, offset, String.valueOf(coupon), null, 1000));
    }

    private ConsumerRecord<String, String> message(long coupon, long offset) {
        String json = """
                {"couponId":%d,"userId":%d,"requestId":"r%d"}
                """.formatted(coupon, offset, offset);
        return new ConsumerRecord<>(Events.ISSUE_REQUEST, 1, offset, 1000, TimestampType.LOG_APPEND_TIME,
                1, json.length(), String.valueOf(coupon), json, new RecordHeaders(), Optional.empty());
    }
}
