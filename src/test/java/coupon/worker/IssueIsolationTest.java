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
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class IssueIsolationTest {
    private final List<String> calls = new CopyOnWriteArrayList<>();

    /** Offset 1 can never be decided. Everything else succeeds at once. */
    private class Decisions extends IssueDecisionService {
        Decisions() {
            super(null, null, null, null, null, null);
        }

        @Override public CampaignCache.Reason decide(List<Entry> batch) {
            long offset = batch.get(0).source().offset();
            calls.add("decide " + offset);
            if (offset == 1) throw new DataIntegrityViolationException("bad row");
            return null;
        }

        @Override public CampaignCache.Reason isolate(Entry entry, String error) {
            calls.add("isolate " + entry.source().offset());
            assertTrue(error.contains("bad row"));
            assertEquals(new Events.Issue(7, 1, "r1"),
                    new KafkaMessages(new ObjectMapper(), null).read(entry.source().value(), Events.Issue.class));
            return null;
        }

        @Override public void skipUnreadable(Events.Message source, String error) {
            calls.add("skip " + source.offset() + " " + source.value());
        }
    }

    @Test void theThirdFailureSetsOneIssueAsideBeforeTheNextOneIsDecided() throws InterruptedException {
        run(new Decisions(), 2, assignment -> done -> {
            assignment.submit(issue(1), done::countDown);
            assignment.submit(issue(2), done::countDown);
        });
        assertEquals(List.of("decide 1", "decide 1", "decide 1", "isolate 1", "decide 2"), calls);
    }

    @Test void theLaneStaysInOrderWhenTheFailureItselfCannotBeStored() throws InterruptedException {
        run(new Decisions() {
            boolean refused;

            @Override public CampaignCache.Reason isolate(Entry entry, String error) {
                super.isolate(entry, error);
                if (refused) return null;
                refused = true;
                throw new QueryTimeoutException("not now");
            }
        }, 2, assignment -> done -> {
            assignment.submit(issue(1), done::countDown);
            assignment.submit(issue(2), done::countDown);
        });
        assertEquals(List.of("decide 1", "decide 1", "decide 1", "isolate 1",
                "decide 1", "decide 1", "decide 1", "isolate 1", "decide 2"), calls);
    }

    @Test void databaseOutagesNeverUseUpAnApplicantsAttempts() throws InterruptedException {
        run(new Decisions() {
            int outages;

            @Override public CampaignCache.Reason decide(List<Entry> batch) {
                calls.add("decide " + batch.get(0).source().offset());
                if (outages++ < 4) throw new QueryTimeoutException("database down");
                return null;
            }
        }, 1, assignment -> done -> assignment.submit(issue(1), done::countDown));
        assertEquals(List.of("decide 1", "decide 1", "decide 1", "decide 1", "decide 1"), calls);
    }

    @Test void anUnreadableRecordIsKeptAndDoesNotStopThePartition() throws InterruptedException {
        run(new Decisions(), 3, assignment -> done -> {
            assignment.submit(record(8, "7", "{broken", TimestampType.LOG_APPEND_TIME), done::countDown);
            // Readable, but the key that decided its order names another coupon.
            assignment.submit(record(9, "5", json(9), TimestampType.LOG_APPEND_TIME), done::countDown);
            assertTrue(assignment.accepting());
            assignment.submit(issue(10), done::countDown);
        });
        assertEquals(3, calls.size());
        assertTrue(calls.containsAll(List.of("skip 8 {broken", "skip 9 " + json(9), "decide 10")), calls.toString());
    }

    @Test void aMisconfiguredTopicStillHoldsThePartition() {
        var dispatcher = dispatcher(new Decisions());
        try (var assignment = dispatcher.new Assignment()) {
            assignment.submit(record(10, "7", json(10), TimestampType.CREATE_TIME), () -> fail("completed"));
            assertFalse(assignment.accepting());
        } finally {
            dispatcher.stop();
        }
        assertEquals(List.of(), calls);
    }

    private interface Script {
        java.util.function.Consumer<CountDownLatch> on(IssueDispatcher.Assignment assignment);
    }

    private void run(IssueDecisionService decisions, int completions, Script script) throws InterruptedException {
        var done = new CountDownLatch(completions);
        var dispatcher = dispatcher(decisions);
        try (var assignment = dispatcher.new Assignment()) {
            script.on(assignment).accept(done);
            assertTrue(done.await(25, TimeUnit.SECONDS), calls.toString());
        } finally {
            dispatcher.stop();
        }
    }

    // One request per transaction keeps the call order independent of batch splitting.
    private static IssueDispatcher dispatcher(IssueDecisionService decisions) {
        return new IssueDispatcher(new KafkaMessages(new ObjectMapper(), null), decisions, null, "ring", 16, 1);
    }

    private static ConsumerRecord<String, String> issue(long offset) {
        return record(offset, "7", json(offset), TimestampType.LOG_APPEND_TIME);
    }

    private static String json(long offset) {
        return "{\"couponId\":7,\"userId\":" + offset + ",\"requestId\":\"r" + offset + "\"}";
    }

    private static ConsumerRecord<String, String> record(long offset, String key, String value, TimestampType type) {
        return new ConsumerRecord<>(Events.ISSUE_REQUEST, 1, offset, 1000, type, 1, value.length(), key, value,
                new RecordHeaders(), Optional.empty());
    }
}
