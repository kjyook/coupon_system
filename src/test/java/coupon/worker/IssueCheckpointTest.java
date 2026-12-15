package coupon.worker;

import coupon.model.Events;
import coupon.repository.ProcessedRecordRepository;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.BitSet;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class IssueCheckpointTest {
    private static final TopicPartition TP = new TopicPartition(Events.ISSUE_REQUEST, 1);
    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);

    @Test void blockedHeadUpdatesAfterOneSecondAndOnlyForChanges() {
        var window = new OffsetWindow(4096, 32);
        var head = window.append(101);
        window.append(102).complete();
        window.append(103).complete();
        var next = window.append(104);
        window.append(105).complete();
        assertNull(window.checkpoint(TP, 0));
        assertNull(window.checkpoint(TP, SECOND - 1));
        var position = window.checkpoint(TP, SECOND);
        assertEquals(101, position.offset());
        assertEquals(position, window.checkpoint(TP, SECOND + 1)); // lost reply
        var hint = IssueCheckpoint.decode(TP, position, 4096);
        assertEquals(3, hint.size());
        assertFalse(hint.contains(101));
        assertFalse(hint.contains(104));
        assertTrue(hint.contains(105));
        assertFalse(hint.contains(106));
        window.committed(position.offset());
        assertEquals(5, window.tracked());
        assertNull(window.checkpoint(TP, 3 * SECOND));
        head.complete();
        var moved = window.checkpoint(TP, 3 * SECOND);
        assertEquals(104, moved.offset());
        assertTrue(IssueCheckpoint.decode(TP, moved, 4096).contains(105));
        window.committed(104);
        next.complete();
        var done = window.checkpoint(TP, 3 * SECOND);
        assertEquals(106, done.offset());
        assertTrue(done.metadata().isEmpty());
    }

    @Test void hundredNewCompletionsTriggerEarlyAndRearmAfterConfirmation() {
        var window = new OffsetWindow(4096, 32);
        window.append(0);
        for (int round = 0; round < 2; round++) {
            for (int i = 1; i <= 99; i++) {
                window.append(round * 100 + i).complete();
                assertNull(window.checkpoint(TP, 0));
            }
            window.append(round * 100 + 100).complete();
            var position = window.checkpoint(TP, 1);
            assertEquals(0, position.offset());
            assertEquals((round + 1) * 100, IssueCheckpoint.decode(TP, position, 4096).size());
            window.committed(0);
        }
    }

    @Test void gapsAndOversizeHintsFallBackToOrdinaryReplay() {
        var window = new OffsetWindow(32);
        window.append(100);
        window.append(102).complete();
        assertNull(window.checkpoint(TP, 0));
        assertNull(window.checkpoint(TP, SECOND));
        var holes = new BitSet();
        holes.set(0, 32);
        assertEquals(108, IssueCheckpoint.encode(TP, 10_000_000, 4096, holes).length());
        holes.set(0, 1528);
        assertEquals(4096, IssueCheckpoint.encode(TP, 0, 4096, holes).length());
        holes.set(1528);
        assertTrue(IssueCheckpoint.encode(TP, 0, 4096, holes).isEmpty());
    }

    @Test void invalidOrUnverifiedPositionsMustNotSkipRequests() {
        var holes = new BitSet();
        holes.set(0);
        holes.set(3);
        String text = IssueCheckpoint.encode(TP, 101, 5, holes);
        var position = new OffsetAndMetadata(101, text);
        assertNull(IssueCheckpoint.decode(TP, null, 4096));
        assertNull(IssueCheckpoint.decode(TP, new OffsetAndMetadata(101, "!?"), 4096));
        assertNull(IssueCheckpoint.decode(TP, new OffsetAndMetadata(101, text.substring(1)), 4096));
        assertNull(IssueCheckpoint.decode(TP, new OffsetAndMetadata(102, text), 4096));
        assertNull(IssueCheckpoint.decode(new TopicPartition(TP.topic(), 0), position, 4096));
        assertNull(IssueCheckpoint.decode(TP, position, 4));
        var hint = IssueCheckpoint.decode(TP, position, 4096);
        assertFalse(hint.verified(TP, proofs(List.of(102L, 105L))));
        assertTrue(hint.verified(TP, proofs(List.of(102L, 103L, 104L, 105L))));
        assertFalse(hint.contains(104)); // A DB proof for a hole does not override the hint.
    }

    private static ProcessedRecordRepository proofs(List<Long> positions) {
        return new ProcessedRecordRepository(null) {
            @Override public List<Long> storedOffsets(String topic, int partition, long from, long end) {
                return positions.stream().filter(x -> x >= from && x < end).limit(2).toList();
            }
        };
    }
}
